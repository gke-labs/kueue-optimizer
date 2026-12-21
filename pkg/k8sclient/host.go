// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package k8sclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	hostClientQPS             = 100
	hostClientBurst           = 200
	defaultHostFieldManager   = "kueue-optimizer"
	restartedAtAnnotationName = "kubectl.kubernetes.io/restartedAt"
)

// HostClient wraps native client-go typed and dynamic clients for managing chambers
// on the host Kubernetes cluster.
type HostClient struct {
	restConfig         *rest.Config
	clientset          kubernetes.Interface
	dynamic            dynamic.Interface
	gvrResolver        *discoveryGVRResolver
	deletePollInterval time.Duration
	newExecExecutor    func(cfg *rest.Config, reqURL *url.URL) (remotecommand.Executor, error)
}

// NewHostClient initializes a HostClient using standard clientcmd loading rules
// (and an explicit kubeconfig path when non-empty) with QPS=100, Burst=200.
func NewHostClient(kubeconfigPath string) (*HostClient, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if trimmed := strings.TrimSpace(kubeconfigPath); trimmed != "" {
		rules.ExplicitPath = trimmed
	}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{})
	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("load host kubeconfig: %w", err))
	}
	return NewHostClientFromConfig(restCfg)
}

// NewHostClientFromConfig initializes a HostClient from an existing rest.Config.
func NewHostClientFromConfig(cfg *rest.Config) (*HostClient, error) {
	if cfg == nil {
		return nil, errors.New("rest.Config must not be nil")
	}
	cfgCopy := rest.CopyConfig(cfg)
	cfgCopy.QPS = hostClientQPS
	cfgCopy.Burst = hostClientBurst

	cs, err := kubernetes.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create host kubernetes clientset: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create host dynamic client: %w", err)
	}
	return &HostClient{
		restConfig:  cfgCopy,
		clientset:   cs,
		dynamic:     dyn,
		gvrResolver: newDiscoveryGVRResolver(cs.Discovery()),
	}, nil
}

// NewHostClientFromClients constructs a HostClient from explicit clients (primarily for testing).
func NewHostClientFromClients(cfg *rest.Config, clientset kubernetes.Interface, dyn dynamic.Interface) *HostClient {
	var disc discovery.DiscoveryInterface
	if clientset != nil {
		disc = clientset.Discovery()
	}
	return &HostClient{
		restConfig:  cfg,
		clientset:   clientset,
		dynamic:     dyn,
		gvrResolver: newDiscoveryGVRResolver(disc),
	}
}

// RESTConfig returns a copy of the underlying host rest.Config.
func (h *HostClient) RESTConfig() *rest.Config {
	if h.restConfig == nil {
		return nil
	}
	return rest.CopyConfig(h.restConfig)
}

// Clientset returns the typed Kubernetes clientset.
func (h *HostClient) Clientset() kubernetes.Interface { return h.clientset }

// Dynamic returns the dynamic Kubernetes client.
func (h *HostClient) Dynamic() dynamic.Interface { return h.dynamic }

// InspectNamespace returns the named host Namespace, or (nil, nil) if it does not exist.
func (h *HostClient) InspectNamespace(ctx context.Context, name string) (*corev1.Namespace, error) {
	ns, err := h.clientset.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, annotateGKEAuthError(fmt.Errorf("get namespace %q: %w", name, err))
	}
	return ns, nil
}

// DeleteNamespace deletes a host Namespace and waits until it is fully removed
// (matching `kubectl delete namespace --ignore-not-found --wait=true`).
func (h *HostClient) DeleteNamespace(ctx context.Context, name string) error {
	err := h.clientset.CoreV1().Namespaces().Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return annotateGKEAuthError(fmt.Errorf("delete namespace %q: %w", name, err))
	}
	pollInterval := h.deletePollInterval
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	pollErr := wait.PollUntilContextTimeout(ctx, pollInterval, 5*time.Minute, true, func(pollCtx context.Context) (bool, error) {
		_, getErr := h.clientset.CoreV1().Namespaces().Get(pollCtx, name, metav1.GetOptions{})
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return true, nil
			}
			return false, annotateGKEAuthError(fmt.Errorf("wait for namespace %q deletion: %w", name, getErr))
		}
		return false, nil
	})
	if pollErr != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("wait for namespace %q deletion cancelled: %w", name, ctx.Err())
		}
		if errors.Is(pollErr, context.DeadlineExceeded) {
			return fmt.Errorf("timed out waiting for namespace %q to finish terminating", name)
		}
		return pollErr
	}
	return nil
}

// GetSecret retrieves a Secret from the host cluster.
func (h *HostClient) GetSecret(ctx context.Context, ns, name string) (*corev1.Secret, error) {
	sec, err := h.clientset.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("get secret %s/%s: %w", ns, name, err))
	}
	return sec, nil
}

// ListAllServices lists Services across all host namespaces (used for NodePort collision avoidance).
func (h *HostClient) ListAllServices(ctx context.Context) (*corev1.ServiceList, error) {
	svcs, err := h.clientset.CoreV1().Services(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("list all services: %w", err))
	}
	return svcs, nil
}

// ListDeployments lists Deployments in a host namespace.
func (h *HostClient) ListDeployments(ctx context.Context, ns string) (*appsv1.DeploymentList, error) {
	deps, err := h.clientset.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("list deployments in %q: %w", ns, err))
	}
	return deps, nil
}

// GetDeployment retrieves a Deployment from a host namespace.
func (h *HostClient) GetDeployment(ctx context.Context, ns, name string) (*appsv1.Deployment, error) {
	dep, err := h.clientset.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("get deployment %s/%s: %w", ns, name, err))
	}
	return dep, nil
}

// PatchDeployment applies a typed patch to a host Deployment.
func (h *HostClient) PatchDeployment(ctx context.Context, ns, name string, patchType types.PatchType, data []byte) (*appsv1.Deployment, error) {
	dep, err := h.clientset.AppsV1().Deployments(ns).Patch(ctx, name, patchType, data, metav1.PatchOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("patch deployment %s/%s: %w", ns, name, err))
	}
	return dep, nil
}

// ScaleDeployment updates spec.replicas on a host Deployment via JSON merge patch.
func (h *HostClient) ScaleDeployment(ctx context.Context, ns, name string, replicas int32) (*appsv1.Deployment, error) {
	var patch struct {
		Spec struct {
			Replicas int32 `json:"replicas"`
		} `json:"spec"`
	}
	patch.Spec.Replicas = replicas
	payload, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("marshal scale patch for %s/%s: %w", ns, name, err)
	}
	return h.PatchDeployment(ctx, ns, name, types.MergePatchType, payload)
}

// RestartDeployment triggers a rolling restart on a host Deployment by stamping
// spec.template.metadata.annotations["kubectl.kubernetes.io/restartedAt"].
func (h *HostClient) RestartDeployment(ctx context.Context, ns, name string) (*appsv1.Deployment, error) {
	var patch struct {
		Spec struct {
			Template struct {
				Metadata struct {
					Annotations map[string]string `json:"annotations"`
				} `json:"metadata"`
			} `json:"template"`
		} `json:"spec"`
	}
	patch.Spec.Template.Metadata.Annotations = map[string]string{
		restartedAtAnnotationName: time.Now().UTC().Format(time.RFC3339),
	}
	payload, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("marshal restart patch for %s/%s: %w", ns, name, err)
	}
	return h.PatchDeployment(ctx, ns, name, types.MergePatchType, payload)
}

// PatchConfigMap applies a typed patch to a host ConfigMap.
func (h *HostClient) PatchConfigMap(ctx context.Context, ns, name string, patchType types.PatchType, data []byte) (*corev1.ConfigMap, error) {
	cm, err := h.clientset.CoreV1().ConfigMaps(ns).Patch(ctx, name, patchType, data, metav1.PatchOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("patch configmap %s/%s: %w", ns, name, err))
	}
	return cm, nil
}

// ListPods lists Pods in a host namespace matching an optional label selector.
func (h *HostClient) ListPods(ctx context.Context, ns, labelSelector string) (*corev1.PodList, error) {
	pods, err := h.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("list pods in %q (selector %q): %w", ns, labelSelector, err))
	}
	return pods, nil
}

// GetPodLogs retrieves container logs from a host Pod.
func (h *HostClient) GetPodLogs(ctx context.Context, ns, podName, container string, tailLines int64, previous bool) (string, error) {
	opts := &corev1.PodLogOptions{
		Container: container,
		Previous:  previous,
	}
	if tailLines > 0 {
		opts.TailLines = ptr.To(tailLines)
	}
	raw, err := h.clientset.CoreV1().Pods(ns).GetLogs(podName, opts).DoRaw(ctx)
	if err != nil {
		return "", annotateGKEAuthError(fmt.Errorf("get logs for pod %s/%s (container %q): %w", ns, podName, container, err))
	}
	return string(raw), nil
}

func newRemoteCommandExecutor(cfg *rest.Config, reqURL *url.URL) (remotecommand.Executor, error) {
	cfgCopy, dialTimeout, err := prepareUpgradeConfig(cfg, nil)
	if err != nil {
		return nil, err
	}
	transport, upgrader, err := newTrackedSPDYRoundTripperFor(cfgCopy, dialTimeout)
	if err != nil {
		return nil, err
	}
	spdyExec, err := remotecommand.NewSPDYExecutorForTransports(transport, upgrader, http.MethodPost, reqURL)
	if err != nil {
		return nil, err
	}
	wsExec, wsErr := remotecommand.NewWebSocketExecutor(cfgCopy, http.MethodGet, reqURL.String())
	if wsErr != nil {
		return spdyExec, nil
	}
	fallbackExec, fbErr := remotecommand.NewFallbackExecutor(wsExec, spdyExec, shouldFallbackToSPDY)
	if fbErr != nil {
		return spdyExec, nil
	}
	return fallbackExec, nil
}

// ExecInDeployment executes cmd inside a ready Pod belonging to depName using WebSocket
// remotecommand with automatic fallback to SPDY.
func (h *HostClient) ExecInDeployment(ctx context.Context, ns, depName, container string, cmd []string) (stdout, stderr string, err error) {
	if len(cmd) == 0 {
		return "", "", errors.New("exec command must be non-empty")
	}
	dep, err := h.GetDeployment(ctx, ns, depName)
	if err != nil {
		return "", "", err
	}
	if dep.Spec.Selector == nil {
		return "", "", fmt.Errorf("deployment %s/%s has no selector", ns, depName)
	}
	sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return "", "", fmt.Errorf("parse selector for deployment %s/%s: %w", ns, depName, err)
	}
	podList, err := h.ListPods(ctx, ns, sel.String())
	if err != nil {
		return "", "", err
	}
	pod, err := selectReadyPod(podList.Items)
	if err != nil {
		return "", "", fmt.Errorf("deployment %s/%s: %w", ns, depName, err)
	}

	targetContainer := strings.TrimSpace(container)
	if targetContainer == "" && len(pod.Spec.Containers) > 0 {
		targetContainer = pod.Spec.Containers[0].Name
	}

	execOpts := &corev1.PodExecOptions{
		Container: targetContainer,
		Command:   cmd,
		Stdout:    true,
		Stderr:    true,
	}
	query, err := scheme.ParameterCodec.EncodeParameters(execOpts, corev1.SchemeGroupVersion)
	if err != nil {
		return "", "", fmt.Errorf("encode exec parameters: %w", err)
	}
	reqURL, err := buildPodSubresourceURL(h.restConfig, ns, pod.Name, "exec", query)
	if err != nil {
		return "", "", err
	}

	execFactory := h.newExecExecutor
	if execFactory == nil {
		execFactory = newRemoteCommandExecutor
	}
	executor, err := execFactory(h.restConfig, reqURL)
	if err != nil {
		return "", "", fmt.Errorf("create remotecommand executor for %s/%s (pod %s): %w", ns, depName, pod.Name, err)
	}

	var outBuf, errBuf bytes.Buffer
	streamErr := executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
	})
	return outBuf.String(), errBuf.String(), streamErr
}

// SSAApplyDocs applies Kubernetes manifest documents via Server-Side Apply using
// dynamic.Interface (Force=true), applying Namespace documents first and consulting
// API discovery for kinds not in the static GroupKind table.
func (h *HostClient) SSAApplyDocs(ctx context.Context, docs []*unstructured.Unstructured, fieldManager string) error {
	if h.dynamic == nil {
		return errors.New("dynamic client must not be nil")
	}
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultHostFieldManager
	}

	flattened := flattenListDocs(docs)
	ordered := schema.OrderNamespacesFirst(flattened)
	patchOpts := metav1.PatchOptions{
		FieldManager: fm,
		Force:        ptr.To(true),
	}

	for _, doc := range ordered {
		apiVersion := doc.GetAPIVersion()
		kind := doc.GetKind()
		name := strings.TrimSpace(doc.GetName())
		ns := strings.TrimSpace(doc.GetNamespace())
		if kind == "" || name == "" {
			return fmt.Errorf("manifest document must define kind and metadata.name (got kind=%q name=%q)", kind, name)
		}

		gvr, namespaced, _ := h.gvrResolver.Resolve(ctx, apiVersion, kind)
		payload, err := doc.MarshalJSON()
		if err != nil {
			return fmt.Errorf("marshal %s %s: %w", kind, name, err)
		}

		var patchErr error
		if namespaced {
			effNS := ns
			if effNS == "" {
				effNS = "default"
			}
			_, patchErr = h.dynamic.Resource(gvr).Namespace(effNS).Patch(ctx, name, types.ApplyPatchType, payload, patchOpts)
		} else {
			_, patchErr = h.dynamic.Resource(gvr).Patch(ctx, name, types.ApplyPatchType, payload, patchOpts)
		}
		if patchErr != nil {
			hdr := schema.DescribeK8sObjHeader(doc.Object)
			safeObj := RedactObjForLogging(doc.Object, "", kind == "Secret")
			yamlStr := formatRedactedObjAsYAML(safeObj)
			return annotateGKEAuthError(fmt.Errorf(
				"SSA apply %s failed: %w\n\n--- Object YAML that caused the issue (%s) ---\n%s\n---",
				hdr, patchErr, hdr, yamlStr,
			))
		}
	}
	return nil
}

// ServiceProxyGet proxies an HTTP GET through the host Kubernetes API server to a Service.
// On non-2xx responses, it returns any raw response body alongside the error so callers
// (such as Prometheus API clients) can inspect structured upstream error payloads.
func (h *HostClient) ServiceProxyGet(ctx context.Context, ns, schemeName, service, port, path string, query map[string]string) ([]byte, error) {
	raw, err := h.clientset.CoreV1().Services(ns).ProxyGet(schemeName, service, port, path, query).DoRaw(ctx)
	if err != nil {
		return raw, annotateGKEAuthError(fmt.Errorf("service proxy GET %s/%s:%s%s: %w", ns, service, port, path, err))
	}
	return raw, nil
}

// PortForwardService starts an in-process Service port-forward on the host cluster.
func (h *HostClient) PortForwardService(ctx context.Context, ns, serviceName string, localPort, remotePort int) (*ServicePortForward, error) {
	return StartServicePortForward(ctx, h.clientset, h.restConfig, ns, serviceName, localPort, remotePort)
}

// RenderKustomize renders a Kustomize directory offline without contacting any cluster.
func (h *HostClient) RenderKustomize(ctx context.Context, dir string) (string, error) {
	return RenderKustomize(ctx, dir)
}

// RenderKustomize executes offline `kubectl --kubeconfig=/dev/null kustomize <dir>`.
func RenderKustomize(ctx context.Context, dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", errors.New("kustomize directory must be non-empty")
	}
	cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig=/dev/null", "kustomize", dir)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errOut := RedactRawTextForLogging(stderr.String(), "", false)
		if errOut != "" {
			return "", fmt.Errorf("kubectl kustomize %q failed: %w: %s", dir, err, errOut)
		}
		return "", fmt.Errorf("kubectl kustomize %q failed: %w", dir, err)
	}
	return stdout.String(), nil
}

func flattenListDocs(docs []*unstructured.Unstructured) []*unstructured.Unstructured {
	out := make([]*unstructured.Unstructured, 0, len(docs))
	for _, d := range docs {
		if d == nil || d.Object == nil {
			continue
		}
		if d.GetKind() == "List" {
			if items := schema.SliceOfMaps(d.Object["items"]); items != nil {
				for _, m := range items {
					out = append(out, &unstructured.Unstructured{Object: m})
				}
				continue
			}
		}
		out = append(out, d)
	}
	return out
}

func annotateGKEAuthError(err error) error {
	if err == nil {
		return nil
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "invalid_rapt") || strings.Contains(lower, "gke-gcloud-auth-plugin") {
		return fmt.Errorf("%w (host cluster GKE credentials expired; re-authenticate with: gcloud auth login && gcloud auth application-default login)", err)
	}
	return err
}
