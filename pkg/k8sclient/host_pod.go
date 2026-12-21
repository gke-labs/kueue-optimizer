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
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var fatalContainerWaitingReasons = map[string]bool{
	"ImagePullBackOff":           true,
	"ErrImagePull":               true,
	"InvalidImageName":           true,
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
	"RunContainerError":          true,
}

func (h *HostClient) podPollInterval() time.Duration {
	if h.deletePollInterval > 0 {
		return h.deletePollInterval
	}
	return 250 * time.Millisecond
}

// CreatePod creates a Pod in a host cluster namespace.
func (h *HostClient) CreatePod(ctx context.Context, ns string, pod *corev1.Pod) (*corev1.Pod, error) {
	created, err := h.clientset.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("create pod %s/%s: %w", ns, pod.Name, err))
	}
	return created, nil
}

// GetPod retrieves a Pod from a host cluster namespace.
func (h *HostClient) GetPod(ctx context.Context, ns, name string) (*corev1.Pod, error) {
	pod, err := h.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, annotateGKEAuthError(fmt.Errorf("get pod %s/%s: %w", ns, name, err))
	}
	return pod, nil
}

// DeletePod deletes a Pod in a host cluster namespace, ignoring NotFound.
func (h *HostClient) DeletePod(ctx context.Context, ns, name string, gracePeriodSeconds *int64) error {
	opts := metav1.DeleteOptions{GracePeriodSeconds: gracePeriodSeconds}
	err := h.clientset.CoreV1().Pods(ns).Delete(ctx, name, opts)
	if err != nil && !apierrors.IsNotFound(err) {
		return annotateGKEAuthError(fmt.Errorf("delete pod %s/%s: %w", ns, name, err))
	}
	return nil
}

// GetClusterNodeArch inspects schedulable Linux nodes on the host cluster and returns
// their GOARCH ("amd64", "arm64", etc.), falling back cleanly when node listing is unavailable.
func (h *HostClient) GetClusterNodeArch(ctx context.Context) (string, error) {
	fallback := "amd64"
	if runtime.GOOS == "linux" && runtime.GOARCH != "" {
		fallback = runtime.GOARCH
	}
	if h == nil || h.clientset == nil {
		return fallback, nil
	}
	nodes, err := h.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 32})
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return fallback, nil
	}
	archCounts := make(map[string]int)
	bestArch := ""
	bestCount := 0
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if n.Spec.Unschedulable {
			continue
		}
		osName := strings.ToLower(strings.TrimSpace(n.Status.NodeInfo.OperatingSystem))
		if osName == "" {
			osName = strings.ToLower(strings.TrimSpace(n.Labels["kubernetes.io/os"]))
		}
		if osName != "" && osName != "linux" {
			continue
		}
		arch := strings.ToLower(strings.TrimSpace(n.Status.NodeInfo.Architecture))
		if arch == "" {
			arch = strings.ToLower(strings.TrimSpace(n.Labels["kubernetes.io/arch"]))
		}
		if arch == "" {
			continue
		}
		archCounts[arch]++
		if archCounts[arch] > bestCount || (archCounts[arch] == bestCount && (bestArch == "" || arch < bestArch)) {
			bestArch = arch
			bestCount = archCounts[arch]
		}
	}
	if bestArch != "" {
		return bestArch, nil
	}
	return fallback, nil
}

// ExecInPodStream executes cmd inside a specific pod container (including running initContainers)
// using WebSocket remotecommand with automatic fallback to SPDY, streaming stdin/stdout/stderr directly.
func (h *HostClient) ExecInPodStream(
	ctx context.Context,
	ns, podName, container string,
	cmd []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
) error {
	if len(cmd) == 0 {
		return errors.New("exec command must be non-empty")
	}
	execOpts := &corev1.PodExecOptions{
		Container: strings.TrimSpace(container),
		Command:   cmd,
		Stdin:     stdin != nil,
		Stdout:    stdout != nil,
		Stderr:    stderr != nil,
	}
	query, err := scheme.ParameterCodec.EncodeParameters(execOpts, corev1.SchemeGroupVersion)
	if err != nil {
		return fmt.Errorf("encode exec parameters: %w", err)
	}
	reqURL, err := buildPodSubresourceURL(h.restConfig, ns, podName, "exec", query)
	if err != nil {
		return err
	}
	execFactory := h.newExecExecutor
	if execFactory == nil {
		execFactory = newRemoteCommandExecutor
	}
	executor, err := execFactory(h.restConfig, reqURL)
	if err != nil {
		return fmt.Errorf("create remotecommand executor for %s/%s (container %q): %w", ns, podName, container, err)
	}
	return executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
	})
}

// UploadTarToPod streams a tar (or gzipped tar) archive into destDir inside a running pod container
// (the same tar-over-exec transport used by kubectl cp).
func (h *HostClient) UploadTarToPod(
	ctx context.Context,
	ns, podName, container, destDir string,
	tarStream io.Reader,
	gzipped bool,
) error {
	if tarStream == nil {
		return errors.New("tarStream must not be nil")
	}
	if strings.TrimSpace(destDir) == "" {
		destDir = "/"
	}
	flags := "-xf"
	if gzipped {
		flags = "-xzf"
	}
	var errBuf bytes.Buffer
	err := h.ExecInPodStream(ctx, ns, podName, container, []string{"tar", flags, "-", "-C", destDir}, tarStream, io.Discard, &errBuf)
	if err != nil {
		if msg := strings.TrimSpace(errBuf.String()); msg != "" {
			return fmt.Errorf("upload tar to %s/%s (%s:%s): %w: %s", ns, podName, container, destDir, err, msg)
		}
		return fmt.Errorf("upload tar to %s/%s (%s:%s): %w", ns, podName, container, destDir, err)
	}
	return nil
}

// DownloadTarFromPod streams a tar (or gzipped tar) archive of srcDir out of a running pod container.
func (h *HostClient) DownloadTarFromPod(
	ctx context.Context,
	ns, podName, container, srcDir string,
	dst io.Writer,
	gzipped bool,
) error {
	if dst == nil {
		return errors.New("dst writer must not be nil")
	}
	if strings.TrimSpace(srcDir) == "" {
		return errors.New("srcDir must be non-empty")
	}
	flags := "-cf"
	if gzipped {
		flags = "-czf"
	}
	var errBuf bytes.Buffer
	err := h.ExecInPodStream(ctx, ns, podName, container, []string{"tar", flags, "-", "-C", srcDir, "."}, nil, dst, &errBuf)
	if err != nil {
		if msg := strings.TrimSpace(errBuf.String()); msg != "" {
			return fmt.Errorf("download tar from %s/%s (%s:%s): %w: %s", ns, podName, container, srcDir, err, msg)
		}
		return fmt.Errorf("download tar from %s/%s (%s:%s): %w", ns, podName, container, srcDir, err)
	}
	return nil
}

// StreamPodLogs follows container logs from a host Pod and copies them to out until EOF or ctx cancellation.
func (h *HostClient) StreamPodLogs(ctx context.Context, ns, podName, container string, out io.Writer) error {
	return h.StreamPodLogsSince(ctx, ns, podName, container, nil, out)
}

// StreamPodLogsSince follows container logs from a host Pod starting at optional sinceTime
// and copies them to out until EOF or ctx cancellation.
func (h *HostClient) StreamPodLogsSince(ctx context.Context, ns, podName, container string, sinceTime *metav1.Time, out io.Writer) error {
	if out == nil {
		out = io.Discard
	}
	opts := &corev1.PodLogOptions{
		Container: strings.TrimSpace(container),
		Follow:    true,
		SinceTime: sinceTime,
	}
	rc, err := h.clientset.CoreV1().Pods(ns).GetLogs(podName, opts).Stream(ctx)
	if err != nil {
		return annotateGKEAuthError(fmt.Errorf("stream logs for pod %s/%s (container %q): %w", ns, podName, container, err))
	}
	defer rc.Close()
	_, copyErr := io.Copy(out, rc)
	if copyErr != nil && ctx.Err() == nil {
		return fmt.Errorf("read log stream for pod %s/%s (container %q): %w", ns, podName, container, copyErr)
	}
	return nil
}

func findContainerStatus(statuses []corev1.ContainerStatus, name string) *corev1.ContainerStatus {
	for i := range statuses {
		if statuses[i].Name == name {
			return &statuses[i]
		}
	}
	return nil
}

func summarizePodConditions(pod *corev1.Pod) string {
	if pod == nil {
		return "pod missing"
	}
	parts := []string{fmt.Sprintf("phase=%s", pod.Status.Phase)}
	for _, c := range pod.Status.Conditions {
		if c.Status == corev1.ConditionFalse && (c.Reason != "" || c.Message != "") {
			parts = append(parts, fmt.Sprintf("%s=%s(%s)", c.Type, c.Reason, c.Message))
		}
	}
	return strings.Join(parts, "; ")
}

// WaitForInitContainerRunning polls until initContainer enters Running state, failing fast on fatal errors.
func (h *HostClient) WaitForInitContainerRunning(ctx context.Context, ns, podName, initContainer string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 3 * time.Minute
	}
	deadline := time.Now().Add(timeout)
	interval := h.podPollInterval()
	lastDiag := "waiting for pod scheduling"
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pod, err := h.GetPod(ctx, ns, podName)
		if err == nil && pod != nil {
			lastDiag = summarizePodConditions(pod)
			if cs := findContainerStatus(pod.Status.InitContainerStatuses, initContainer); cs != nil {
				if cs.State.Running != nil {
					return nil
				}
				if cs.State.Terminated != nil {
					return fmt.Errorf(
						"initContainer %q in pod %s/%s terminated before upload (exit=%d reason=%s message=%s)",
						initContainer, ns, podName, cs.State.Terminated.ExitCode, cs.State.Terminated.Reason, cs.State.Terminated.Message,
					)
				}
				if cs.State.Waiting != nil {
					lastDiag = fmt.Sprintf("initContainer %s waiting: %s (%s)", initContainer, cs.State.Waiting.Reason, cs.State.Waiting.Message)
					if fatalContainerWaitingReasons[cs.State.Waiting.Reason] {
						return fmt.Errorf("initContainer %q in pod %s/%s failed: %s: %s", initContainer, ns, podName, cs.State.Waiting.Reason, cs.State.Waiting.Message)
					}
				}
			}
			if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
				return fmt.Errorf("pod %s/%s entered terminal phase %s before initContainer %q became running (%s)", ns, podName, pod.Status.Phase, initContainer, lastDiag)
			}
		} else if err != nil {
			lastDiag = err.Error()
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return fmt.Errorf("timed out waiting for initContainer %q in pod %s/%s to become running (%s)", initContainer, ns, podName, lastDiag)
		}
		if err := schema.SleepContext(ctx, min(interval, rem)); err != nil {
			return err
		}
	}
}

// WaitForContainerStartedOrTerminated polls until container is Running or Terminated.
func (h *HostClient) WaitForContainerStartedOrTerminated(ctx context.Context, ns, podName, container string, timeout time.Duration) (*corev1.ContainerStatus, error) {
	if timeout <= 0 {
		timeout = 3 * time.Minute
	}
	deadline := time.Now().Add(timeout)
	interval := h.podPollInterval()
	lastDiag := "waiting for container start"
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pod, err := h.GetPod(ctx, ns, podName)
		if err == nil && pod != nil {
			lastDiag = summarizePodConditions(pod)
			for i := range pod.Status.InitContainerStatuses {
				ics := &pod.Status.InitContainerStatuses[i]
				if ics.State.Terminated != nil && ics.State.Terminated.ExitCode != 0 {
					return nil, fmt.Errorf(
						"initContainer %q in pod %s/%s exited with code %d (%s: %s)",
						ics.Name, ns, podName, ics.State.Terminated.ExitCode, ics.State.Terminated.Reason, ics.State.Terminated.Message,
					)
				}
			}
			if cs := findContainerStatus(pod.Status.ContainerStatuses, container); cs != nil {
				if cs.State.Running != nil || cs.State.Terminated != nil {
					cp := *cs
					return &cp, nil
				}
				if cs.State.Waiting != nil {
					lastDiag = fmt.Sprintf("container %s waiting: %s (%s)", container, cs.State.Waiting.Reason, cs.State.Waiting.Message)
					if fatalContainerWaitingReasons[cs.State.Waiting.Reason] {
						return nil, fmt.Errorf("container %q in pod %s/%s failed: %s: %s", container, ns, podName, cs.State.Waiting.Reason, cs.State.Waiting.Message)
					}
				}
			}
		} else if err != nil {
			lastDiag = err.Error()
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return nil, fmt.Errorf("timed out waiting for container %q in pod %s/%s to start (%s)", container, ns, podName, lastDiag)
		}
		if err := schema.SleepContext(ctx, min(interval, rem)); err != nil {
			return nil, err
		}
	}
}

// WaitForPodContainerExit polls until container reaches State.Terminated and returns its exit code and reason.
func (h *HostClient) WaitForPodContainerExit(ctx context.Context, ns, podName, container string, timeout time.Duration) (int32, string, string, error) {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	deadline := time.Now().Add(timeout)
	interval := h.podPollInterval()
	lastDiag := "container still running"
	for {
		if err := ctx.Err(); err != nil {
			return 1, "", "", err
		}
		pod, err := h.GetPod(ctx, ns, podName)
		if err == nil && pod != nil {
			lastDiag = summarizePodConditions(pod)
			if cs := findContainerStatus(pod.Status.ContainerStatuses, container); cs != nil {
				if cs.State.Terminated != nil {
					return cs.State.Terminated.ExitCode, cs.State.Terminated.Reason, cs.State.Terminated.Message, nil
				}
			}
			if pod.Status.Phase == corev1.PodFailed {
				return 1, pod.Status.Reason, pod.Status.Message, nil
			}
		} else if err != nil {
			lastDiag = err.Error()
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return 1, "", "", fmt.Errorf("timed out waiting for container %q in pod %s/%s to terminate (%s)", container, ns, podName, lastDiag)
		}
		if err := schema.SleepContext(ctx, min(interval, rem)); err != nil {
			return 1, "", "", err
		}
	}
}

// EnsureTestrunnerRBAC creates or updates least-privilege namespace-scoped RBAC for the in-cluster
// testrunner Pod: a ServiceAccount, Role, and RoleBinding in managerNS plus Role/RoleBindings in
// any workerNamespaces (for MultiKueue health checks and simulated worker outages).
// All RBAC objects reside strictly inside chamber namespaces and are cleaned up with the namespaces.
func (h *HostClient) EnsureTestrunnerRBAC(ctx context.Context, managerNS string, workerNamespaces []string, saName string) error {
	if strings.TrimSpace(managerNS) == "" {
		return errors.New("managerNS must be non-empty")
	}
	if strings.TrimSpace(saName) == "" {
		saName = "kueue-optimizer-testrunner"
	}
	labels := map[string]string{
		"app.kubernetes.io/name":    saName,
		"app.kubernetes.io/part-of": "kueue-optimizer",
	}

	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: managerNS,
			Labels:    labels,
		},
	}
	if _, err := h.clientset.CoreV1().ServiceAccounts(managerNS).Create(ctx, sa, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return annotateGKEAuthError(fmt.Errorf("create ServiceAccount %s/%s: %w", managerNS, saName, err))
	}

	ensureRoleAndBinding := func(targetNS string, allowDeploymentPatch bool) error {
		rules := []rbacv1.PolicyRule{
			{
				APIGroups: []string{""},
				Resources: []string{"pods"},
				Verbs:     []string{"get", "list"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"configmaps"},
				Verbs:     []string{"get"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"services/proxy"},
				Verbs:     []string{"get"},
			},
			{
				APIGroups: []string{"apps"},
				Resources: []string{"deployments"},
				Verbs:     []string{"get", "list"},
			},
		}
		if allowDeploymentPatch {
			// Narrow worker-outage scaling permission strictly to kwok-kube-apiserver.
			rules = append(rules, rbacv1.PolicyRule{
				APIGroups:     []string{"apps"},
				Resources:     []string{"deployments"},
				ResourceNames: []string{"kwok-kube-apiserver"},
				Verbs:         []string{"patch"},
			})
		}
		role := &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saName,
				Namespace: targetNS,
				Labels:    labels,
			},
			Rules: rules,
		}
		if _, err := h.clientset.RbacV1().Roles(targetNS).Create(ctx, role, metav1.CreateOptions{}); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return annotateGKEAuthError(fmt.Errorf("create Role %s/%s: %w", targetNS, saName, err))
			}
			if _, updErr := h.clientset.RbacV1().Roles(targetNS).Update(ctx, role, metav1.UpdateOptions{}); updErr != nil {
				return annotateGKEAuthError(fmt.Errorf("update Role %s/%s: %w", targetNS, saName, updErr))
			}
		}

		rb := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saName,
				Namespace: targetNS,
				Labels:    labels,
			},
			Subjects: []rbacv1.Subject{
				{
					Kind:      rbacv1.ServiceAccountKind,
					Name:      saName,
					Namespace: managerNS,
				},
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "Role",
				Name:     saName,
			},
		}
		if _, err := h.clientset.RbacV1().RoleBindings(targetNS).Create(ctx, rb, metav1.CreateOptions{}); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return annotateGKEAuthError(fmt.Errorf("create RoleBinding %s/%s: %w", targetNS, saName, err))
			}
			if _, updErr := h.clientset.RbacV1().RoleBindings(targetNS).Update(ctx, rb, metav1.UpdateOptions{}); updErr != nil {
				return annotateGKEAuthError(fmt.Errorf("update RoleBinding %s/%s: %w", targetNS, saName, updErr))
			}
		}
		return nil
	}

	if err := ensureRoleAndBinding(managerNS, false); err != nil {
		return err
	}
	seen := map[string]bool{managerNS: true}
	for _, wNS := range workerNamespaces {
		trimmed := strings.TrimSpace(wNS)
		if trimmed == "" || seen[trimmed] {
			continue
		}
		seen[trimmed] = true
		if err := ensureRoleAndBinding(trimmed, true); err != nil {
			return err
		}
	}
	return nil
}
