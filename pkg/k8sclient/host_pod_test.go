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
	"io"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

type fakeStreamExecutor struct {
	reqURL  *url.URL
	onRun   func(opts remotecommand.StreamOptions) error
	lastCmd []string
}

func (f *fakeStreamExecutor) Stream(opts remotecommand.StreamOptions) error {
	return f.StreamWithContext(context.Background(), opts)
}

func (f *fakeStreamExecutor) StreamWithContext(_ context.Context, opts remotecommand.StreamOptions) error {
	if f.onRun != nil {
		return f.onRun(opts)
	}
	return nil
}

func TestUploadAndDownloadTarToPod(t *testing.T) {
	var capturedURL *url.URL
	var uploaded bytes.Buffer

	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, fake.NewSimpleClientset(), nil)
	h.newExecExecutor = func(_ *rest.Config, reqURL *url.URL) (remotecommand.Executor, error) {
		capturedURL = reqURL
		return &fakeStreamExecutor{
			reqURL: reqURL,
			onRun: func(opts remotecommand.StreamOptions) error {
				if opts.Stdin != nil {
					_, err := io.Copy(&uploaded, opts.Stdin)
					return err
				}
				if opts.Stdout != nil {
					_, err := opts.Stdout.Write([]byte("tar-download-payload"))
					return err
				}
				return nil
			},
		}, nil
	}

	if err := h.UploadTarToPod(context.Background(), "chamber-1", "runner-pod", "stage-files", "/workspace", strings.NewReader("tar-upload-payload"), true); err != nil {
		t.Fatalf("UploadTarToPod failed: %v", err)
	}
	if uploaded.String() != "tar-upload-payload" {
		t.Fatalf("unexpected uploaded bytes: %q", uploaded.String())
	}
	if capturedURL == nil || !strings.Contains(capturedURL.Path, "/namespaces/chamber-1/pods/runner-pod/exec") {
		t.Fatalf("unexpected exec URL path: %v", capturedURL)
	}
	q := capturedURL.Query()
	if q.Get("container") != "stage-files" || q.Get("stdin") != "true" {
		t.Fatalf("unexpected exec query: %v", q)
	}
	wantCmd := []string{"tar", "-xzf", "-", "-C", "/workspace"}
	if !slices.Equal(q["command"], wantCmd) {
		t.Fatalf("unexpected upload command: got %v, want %v", q["command"], wantCmd)
	}

	var downloaded bytes.Buffer
	if err := h.DownloadTarFromPod(context.Background(), "chamber-1", "runner-pod", "testrunner", "/workspace/out", &downloaded, true); err != nil {
		t.Fatalf("DownloadTarFromPod failed: %v", err)
	}
	if downloaded.String() != "tar-download-payload" {
		t.Fatalf("unexpected downloaded bytes: %q", downloaded.String())
	}
	q = capturedURL.Query()
	wantDownCmd := []string{"tar", "-czf", "-", "-C", "/workspace/out", "."}
	if !slices.Equal(q["command"], wantDownCmd) {
		t.Fatalf("unexpected download command: got %v, want %v", q["command"], wantDownCmd)
	}
}

func TestUploadTarToPodIncludesStderrOnFailure(t *testing.T) {
	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, fake.NewSimpleClientset(), nil)
	h.newExecExecutor = func(_ *rest.Config, _ *url.URL) (remotecommand.Executor, error) {
		return &fakeStreamExecutor{
			onRun: func(opts remotecommand.StreamOptions) error {
				_, _ = opts.Stderr.Write([]byte("tar: short read\n"))
				return errors.New("command terminated with exit code 1")
			},
		}, nil
	}
	err := h.UploadTarToPod(context.Background(), "chamber-1", "runner-pod", "stage-files", "/workspace", strings.NewReader("bad"), false)
	if err == nil || !strings.Contains(err.Error(), "tar: short read") {
		t.Fatalf("expected stderr detail in error, got: %v", err)
	}
}

func TestEnsureTestrunnerRBAC(t *testing.T) {
	cs := fake.NewSimpleClientset()
	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, cs, nil)

	if err := h.EnsureTestrunnerRBAC(context.Background(), "mk-mgr", []string{"mk-w1", "mk-w2", "mk-mgr"}, "kueue-optimizer-testrunner"); err != nil {
		t.Fatalf("EnsureTestrunnerRBAC failed: %v", err)
	}
	// Idempotent re-apply must succeed.
	if err := h.EnsureTestrunnerRBAC(context.Background(), "mk-mgr", []string{"mk-w1", "mk-w2"}, "kueue-optimizer-testrunner"); err != nil {
		t.Fatalf("second EnsureTestrunnerRBAC failed: %v", err)
	}

	if _, err := cs.CoreV1().ServiceAccounts("mk-mgr").Get(context.Background(), "kueue-optimizer-testrunner", metav1.GetOptions{}); err != nil {
		t.Fatalf("missing ServiceAccount in manager namespace: %v", err)
	}
	mgrRole, err := cs.RbacV1().Roles("mk-mgr").Get(context.Background(), "kueue-optimizer-testrunner", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("missing Role in manager namespace: %v", err)
	}
	for _, r := range mgrRole.Rules {
		if slices.Contains(r.Resources, "secrets") {
			t.Fatalf("testrunner Role must not grant secret permissions: %+v", mgrRole.Rules)
		}
		if slices.Contains(r.Resources, "deployments") && slices.Contains(r.Verbs, "patch") {
			t.Fatalf("manager Role does not need deployments/patch: %+v", r)
		}
	}

	for _, wNS := range []string{"mk-w1", "mk-w2"} {
		wRole, err := cs.RbacV1().Roles(wNS).Get(context.Background(), "kueue-optimizer-testrunner", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("missing Role in worker namespace %s: %v", wNS, err)
		}
		hasPatch := false
		for _, r := range wRole.Rules {
			if slices.Contains(r.Resources, "deployments") && slices.Contains(r.Verbs, "patch") {
				if !slices.Equal(r.ResourceNames, []string{"kwok-kube-apiserver"}) {
					t.Fatalf("worker %s deployments/patch must be scoped to kwok-kube-apiserver, got %v", wNS, r.ResourceNames)
				}
				hasPatch = true
			}
		}
		if !hasPatch {
			t.Fatalf("worker Role in %s must allow deployments/patch for outage simulation", wNS)
		}
		rb, err := cs.RbacV1().RoleBindings(wNS).Get(context.Background(), "kueue-optimizer-testrunner", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("missing RoleBinding in worker namespace %s: %v", wNS, err)
		}
		if len(rb.Subjects) != 1 || rb.Subjects[0].Namespace != "mk-mgr" {
			t.Fatalf("unexpected RoleBinding subjects in %s: %+v", wNS, rb.Subjects)
		}
	}
}

func TestWaitForInitContainerAndExit(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-1", Namespace: "ch-1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  "stage-files",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  "testrunner",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}},
				},
			},
		},
	}
	cs := fake.NewSimpleClientset(pod)
	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, cs, nil)
	h.deletePollInterval = 10 * time.Millisecond

	if err := h.WaitForInitContainerRunning(context.Background(), "ch-1", "runner-1", "stage-files", time.Second); err != nil {
		t.Fatalf("WaitForInitContainerRunning failed: %v", err)
	}
	csOut, err := h.WaitForContainerStartedOrTerminated(context.Background(), "ch-1", "runner-1", "testrunner", time.Second)
	if err != nil || csOut == nil || csOut.State.Terminated == nil {
		t.Fatalf("WaitForContainerStartedOrTerminated unexpected result: status=%+v err=%v", csOut, err)
	}
	code, reason, _, err := h.WaitForPodContainerExit(context.Background(), "ch-1", "runner-1", "testrunner", time.Second)
	if err != nil || code != 0 || reason != "Completed" {
		t.Fatalf("WaitForPodContainerExit unexpected: code=%d reason=%q err=%v", code, reason, err)
	}
}

func TestWaitForInitContainerFailsFastOnImagePullBackOff(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-bad", Namespace: "ch-1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "stage-files",
					State: corev1.ContainerState{
						Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "not found"},
					},
				},
			},
		},
	}
	cs := fake.NewSimpleClientset(pod)
	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, cs, nil)
	h.deletePollInterval = 10 * time.Millisecond

	err := h.WaitForInitContainerRunning(context.Background(), "ch-1", "runner-bad", "stage-files", 5*time.Second)
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
		t.Fatalf("expected fast ImagePullBackOff failure, got: %v", err)
	}
}

func TestGetClusterNodeArch(t *testing.T) {
	n1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{OperatingSystem: "linux", Architecture: "arm64"}},
	}
	cs := fake.NewSimpleClientset(n1)
	h := NewHostClientFromClients(&rest.Config{Host: "https://127.0.0.1:6443"}, cs, nil)
	arch, err := h.GetClusterNodeArch(context.Background())
	if err != nil || arch != "arm64" {
		t.Fatalf("expected arm64, got %q (err=%v)", arch, err)
	}
}
