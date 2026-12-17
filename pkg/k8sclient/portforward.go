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
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// IsLocalhostPortOpen reports whether localhost:<port> (IPv4 127.0.0.1 or IPv6 ::1)
// currently has a listening or bound socket. It uses both an active TCP connect probe
// (to catch wildcard listeners on 0.0.0.0/::) and a SO_REUSEADDR bind probe (ignoring
// residual TIME_WAIT sockets while detecting EADDRINUSE/EACCES).
func IsLocalhostPortOpen(port int, timeout time.Duration) bool {
	if port <= 0 || port > 65535 {
		return false
	}
	if timeout <= 0 {
		timeout = 250 * time.Millisecond
	}

	portStr := strconv.Itoa(port)
	probes := []struct {
		network string
		addr    string
		ipv6    bool
	}{
		{network: "tcp4", addr: net.JoinHostPort("127.0.0.1", portStr), ipv6: false},
		{network: "tcp6", addr: net.JoinHostPort("::1", portStr), ipv6: true},
	}

	// 1. Active TCP connect catches listeners on 127.0.0.1, 0.0.0.0, ::1, and ::.
	for _, p := range probes {
		conn, err := net.DialTimeout(p.network, p.addr, timeout)
		if err == nil {
			_ = conn.Close()
			return true
		}
	}

	// 2. Bind probe with SO_REUSEADDR (+ IPV6_V6ONLY) avoids TIME_WAIT false positives
	// while still catching non-listening bound sockets and privileged ports.
	for _, p := range probes {
		lc := net.ListenConfig{
			Control: func(_, _ string, c syscall.RawConn) error {
				var ctrlErr error
				err := c.Control(func(fd uintptr) {
					_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
					if p.ipv6 {
						_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY, 1)
					}
				})
				if err != nil {
					return err
				}
				return ctrlErr
			},
		}
		ln, err := lc.Listen(context.Background(), p.network, p.addr)
		if err != nil {
			if errors.Is(err, syscall.EADDRINUSE) || errors.Is(err, syscall.EACCES) {
				return true
			}
			continue
		}
		_ = ln.Close()
	}

	return false
}

// WaitLocalhostPortFree waits until localhost:<port> becomes free or wait expires.
func WaitLocalhostPortFree(ctx context.Context, port int, wait time.Duration) bool {
	if wait < 0 {
		wait = 0
	}
	deadline := time.Now().Add(wait)
	for {
		if !IsLocalhostPortOpen(port, 200*time.Millisecond) {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		if err := schema.SleepContext(ctx, 100*time.Millisecond); err != nil {
			return false
		}
	}
}

// ResolveServiceTargetPod looks up a Kubernetes Service, finds a backing Pod matching
// its selector (preferring a non-terminating Running+Ready Pod), and maps remotePort
// through the Service's targetPort (numeric or named container port).
func ResolveServiceTargetPod(
	ctx context.Context,
	clientset kubernetes.Interface,
	namespace, serviceName string,
	remotePort int,
) (podName string, podPort int, err error) {
	if clientset == nil {
		return "", 0, errors.New("clientset must not be nil")
	}
	if remotePort <= 0 || remotePort > 65535 {
		return "", 0, fmt.Errorf("invalid remote port %d for service %s/%s", remotePort, namespace, serviceName)
	}
	svc, err := clientset.CoreV1().Services(namespace).Get(ctx, serviceName, metav1.GetOptions{})
	if err != nil {
		return "", 0, fmt.Errorf("get service %s/%s: %w", namespace, serviceName, err)
	}
	if len(svc.Spec.Selector) == 0 {
		return "", 0, fmt.Errorf("service %s/%s has no pod selector", namespace, serviceName)
	}

	selector := labels.Set(svc.Spec.Selector).AsSelector().String()
	podList, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return "", 0, fmt.Errorf("list pods for service %s/%s (selector %q): %w", namespace, serviceName, selector, err)
	}
	pod, err := selectReadyPod(podList.Items)
	if err != nil {
		return "", 0, fmt.Errorf("service %s/%s: %w", namespace, serviceName, err)
	}

	resolvedPort, err := resolveServicePortToPodPort(svc, pod, remotePort)
	if err != nil {
		return "", 0, fmt.Errorf("service %s/%s pod %s: %w", namespace, serviceName, pod.Name, err)
	}
	return pod.Name, resolvedPort, nil
}

func selectReadyPod(pods []corev1.Pod) (*corev1.Pod, error) {
	var readyRunning []corev1.Pod
	var otherRunning []corev1.Pod

	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		if isPodReady(&p) {
			readyRunning = append(readyRunning, p)
		} else {
			otherRunning = append(otherRunning, p)
		}
	}

	pick := func(candidates []corev1.Pod) *corev1.Pod {
		sort.Slice(candidates, func(i, j int) bool {
			ti := candidates[i].CreationTimestamp.Time
			tj := candidates[j].CreationTimestamp.Time
			if !ti.Equal(tj) {
				return ti.Before(tj)
			}
			return candidates[i].Name < candidates[j].Name
		})
		chosen := candidates[0]
		return &chosen
	}

	if len(readyRunning) > 0 {
		return pick(readyRunning), nil
	}
	if len(otherRunning) > 0 {
		return pick(otherRunning), nil
	}
	return nil, errors.New("no running non-terminating pods found")
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func resolveServicePortToPodPort(svc *corev1.Service, pod *corev1.Pod, remotePort int) (int, error) {
	for _, sp := range svc.Spec.Ports {
		if int(sp.Port) != remotePort {
			continue
		}
		switch sp.TargetPort.Type {
		case intstr.Int:
			if sp.TargetPort.IntVal > 0 {
				return int(sp.TargetPort.IntVal), nil
			}
			return remotePort, nil
		case intstr.String:
			if sp.TargetPort.StrVal == "" {
				return remotePort, nil
			}
			return lookupNamedPodPort(pod, sp.TargetPort.StrVal)
		default:
			return remotePort, nil
		}
	}
	return remotePort, nil
}

func lookupNamedPodPort(pod *corev1.Pod, portName string) (int, error) {
	for _, c := range pod.Spec.Containers {
		for _, cp := range c.Ports {
			if cp.Name == portName && cp.ContainerPort > 0 {
				return int(cp.ContainerPort), nil
			}
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		for _, cp := range ic.Ports {
			if cp.Name == portName && cp.ContainerPort > 0 {
				return int(cp.ContainerPort), nil
			}
		}
	}
	return 0, fmt.Errorf("named targetPort %q not found on pod %s", portName, pod.Name)
}

func buildPodSubresourceURL(restCfg *rest.Config, namespace, podName, subresource string, query url.Values) (*url.URL, error) {
	if restCfg == nil || strings.TrimSpace(restCfg.Host) == "" {
		return nil, errors.New("rest.Config host must be non-empty")
	}
	rawHost := strings.TrimSpace(restCfg.Host)
	if !strings.Contains(rawHost, "://") {
		rawHost = "https://" + rawHost
	}
	u, err := url.Parse(rawHost)
	if err != nil {
		return nil, fmt.Errorf("parse rest.Config host %q: %w", restCfg.Host, err)
	}
	basePath := strings.TrimRight(u.Path, "/")
	u.Path = fmt.Sprintf(
		"%s/api/v1/namespaces/%s/pods/%s/%s",
		basePath,
		url.PathEscape(namespace),
		url.PathEscape(podName),
		subresource,
	)
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	return u, nil
}

// lockedBuffer is a concurrency-safe bounded writer for PortForwarder stdout/stderr.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.max > 0 && b.buf.Len()+len(p) > b.max {
		excess := b.buf.Len() + len(p) - b.max
		if excess >= b.buf.Len() {
			b.buf.Reset()
		} else {
			b.buf.Next(excess)
		}
		if len(p) > b.max {
			p = p[len(p)-b.max:]
		}
	}
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

// ServicePortForward manages an in-process SPDY Kubernetes Service port-forward
// bound exclusively on 127.0.0.1 with zero subprocesses.
type ServicePortForward struct {
	mu        sync.RWMutex
	started   bool
	localPort int
	stopCh    chan struct{}
	readyCh   chan struct{}
	doneCh    chan struct{}
	stopOnce  sync.Once
	fw        *portforward.PortForwarder
	err       error
}

// NewServicePortForward allocates an unstarted ServicePortForward instance.
func NewServicePortForward() *ServicePortForward {
	return &ServicePortForward{
		readyCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

// StartServicePortForward creates and starts an in-process Service port-forward.
func StartServicePortForward(
	ctx context.Context,
	clientset kubernetes.Interface,
	restCfg *rest.Config,
	namespace, serviceName string,
	localPort, remotePort int,
) (*ServicePortForward, error) {
	pf := NewServicePortForward()
	if err := pf.Start(ctx, clientset, restCfg, namespace, serviceName, localPort, remotePort); err != nil {
		return nil, err
	}
	return pf, nil
}

// Start resolves the Service to a ready backing Pod, checks local port availability
// when localPort > 0, binds 127.0.0.1:<localPort> (or an OS-assigned ephemeral port
// when localPort == 0), and runs SPDY port-forwarding in a background goroutine.
func (p *ServicePortForward) Start(
	ctx context.Context,
	clientset kubernetes.Interface,
	restCfg *rest.Config,
	namespace, serviceName string,
	localPort, remotePort int,
) error {
	if localPort < 0 || localPort > 65535 {
		return fmt.Errorf("invalid local port %d", localPort)
	}
	if localPort > 0 && IsLocalhostPortOpen(localPort, 250*time.Millisecond) {
		return fmt.Errorf(
			"local port 127.0.0.1:%d is already in use; refusing to adopt an unverified listener for service %s/%s",
			localPort, namespace, serviceName,
		)
	}

	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return errors.New("ServicePortForward is already started")
	}
	if p.readyCh == nil {
		p.readyCh = make(chan struct{})
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	p.stopCh = stopCh
	p.doneCh = doneCh
	p.stopOnce = sync.Once{}
	p.started = true
	p.mu.Unlock()

	resetOnError := func() {
		p.mu.Lock()
		p.started = false
		p.stopCh = nil
		p.doneCh = nil
		p.mu.Unlock()
	}

	podName, podPort, err := ResolveServiceTargetPod(ctx, clientset, namespace, serviceName, remotePort)
	if err != nil {
		resetOnError()
		return err
	}

	reqURL, err := buildPodSubresourceURL(restCfg, namespace, podName, "portforward", nil)
	if err != nil {
		resetOnError()
		return err
	}

	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		resetOnError()
		return fmt.Errorf("create SPDY round tripper: %w", err)
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, reqURL)
	fwReadyCh := make(chan struct{})
	outBuf := &lockedBuffer{max: 8192}
	errBuf := &lockedBuffer{max: 8192}
	portMapping := fmt.Sprintf("%d:%d", localPort, podPort)

	fw, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{portMapping}, stopCh, fwReadyCh, outBuf, errBuf)
	if err != nil {
		resetOnError()
		return fmt.Errorf("create port-forwarder for %s/%s (%s): %w", namespace, serviceName, portMapping, err)
	}

	p.mu.Lock()
	p.fw = fw
	p.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		defer close(doneCh)
		runErr := fw.ForwardPorts()
		p.mu.Lock()
		p.err = runErr
		p.mu.Unlock()
		errCh <- runErr
	}()

	select {
	case <-fwReadyCh:
		forwarded, portErr := fw.GetPorts()
		if portErr != nil || len(forwarded) == 0 {
			p.Close()
			return fmt.Errorf("read bound port for %s/%s: %w", namespace, serviceName, portErr)
		}
		boundPort := int(forwarded[0].Local)
		if localPort > 0 && boundPort != localPort {
			p.Close()
			return fmt.Errorf("expected port-forward on 127.0.0.1:%d, got %d", localPort, boundPort)
		}
		p.mu.Lock()
		p.localPort = boundPort
		readyCh := p.readyCh
		p.mu.Unlock()
		close(readyCh)
		return nil

	case runErr := <-errCh:
		p.Close()
		detail := errBuf.String()
		if detail != "" {
			return fmt.Errorf("port-forward to %s/%s (pod %s:%d) failed: %w: %s", namespace, serviceName, podName, podPort, runErr, detail)
		}
		return fmt.Errorf("port-forward to %s/%s (pod %s:%d) failed: %w", namespace, serviceName, podName, podPort, runErr)

	case <-ctx.Done():
		p.Close()
		return fmt.Errorf("port-forward to %s/%s timed out or cancelled: %w", namespace, serviceName, ctx.Err())
	}
}

// LocalPort returns the actual bound local TCP port on 127.0.0.1 (including OS-assigned ephemeral ports).
func (p *ServicePortForward) LocalPort() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.localPort
}

// Ready returns a channel that is closed once the local port is bound and forwarding is active.
func (p *ServicePortForward) Ready() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.readyCh == nil {
		p.readyCh = make(chan struct{})
	}
	return p.readyCh
}

// Done returns a channel that is closed when the forwarding goroutine exits.
func (p *ServicePortForward) Done() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.doneCh == nil {
		p.doneCh = make(chan struct{})
	}
	return p.doneCh
}

// Err returns the terminal error from ForwardPorts, if any.
func (p *ServicePortForward) Err() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.err
}

// Close cleanly terminates the in-process port-forward and waits briefly for socket teardown.
func (p *ServicePortForward) Close() {
	p.mu.RLock()
	stopCh := p.stopCh
	doneCh := p.doneCh
	fw := p.fw
	p.mu.RUnlock()

	if stopCh != nil {
		p.stopOnce.Do(func() {
			close(stopCh)
		})
	}
	if doneCh != nil {
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-doneCh:
		case <-timer.C:
			if fw != nil {
				fw.Close()
			}
		}
		timer.Stop()
	} else if fw != nil {
		fw.Close()
	}
}
