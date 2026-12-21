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

package runner

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestBuildInClusterTestrunnerPodSpec(t *testing.T) {
	pod := buildInClusterTestrunnerPod("chamber-01", "kueue-optimizer-testrunner-abcd1234", "", "small", "arm64")
	if pod.Namespace != "chamber-01" || pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("unexpected pod metadata/restartPolicy: %+v", pod.ObjectMeta)
	}
	if pod.Spec.NodeSelector["kubernetes.io/arch"] != "arm64" {
		t.Fatalf("expected kubernetes.io/arch=arm64 nodeSelector, got %v", pod.Spec.NodeSelector)
	}
	if pod.Spec.ServiceAccountName != inClusterServiceAccountName {
		t.Fatalf("unexpected ServiceAccountName: %q", pod.Spec.ServiceAccountName)
	}
	if pod.Spec.SecurityContext == nil || pod.Spec.SecurityContext.RunAsNonRoot == nil || !*pod.Spec.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected Restricted PSS runAsNonRoot pod security context")
	}

	// Verify temporary storage ONLY (emptyDir: {}, never PVC, never memory tmpfs).
	var workspaceVol *corev1.Volume
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.PersistentVolumeClaim != nil {
			t.Fatalf("testrunner pod must not use a PersistentVolumeClaim (volume %q)", v.Name)
		}
		if v.Name == "workspace" {
			workspaceVol = v
		}
	}
	if workspaceVol == nil || workspaceVol.EmptyDir == nil {
		t.Fatalf("expected workspace volume backed by EmptyDir")
	}
	if workspaceVol.EmptyDir.Medium != "" {
		t.Fatalf("expected node container temporary storage emptyDir (medium == \"\"), got %q", workspaceVol.EmptyDir.Medium)
	}

	// Verify initContainer waits for /workspace/test-upload-complete.
	if len(pod.Spec.InitContainers) != 1 {
		t.Fatalf("expected 1 initContainer, got %d", len(pod.Spec.InitContainers))
	}
	ic := pod.Spec.InitContainers[0]
	if ic.Name != inClusterInitContainerName {
		t.Fatalf("unexpected initContainer name: %q", ic.Name)
	}
	joinedCmd := strings.Join(ic.Command, " ")
	if !strings.Contains(joinedCmd, "/workspace/test-upload-complete") {
		t.Fatalf("initContainer must wait for /workspace/test-upload-complete, got %q", joinedCmd)
	}
	if ic.SecurityContext == nil || ic.SecurityContext.ReadOnlyRootFilesystem == nil || !*ic.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("initContainer must enforce readOnlyRootFilesystem=true")
	}

	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != inClusterMainContainerName {
		t.Fatalf("unexpected main containers: %+v", pod.Spec.Containers)
	}
	mc := pod.Spec.Containers[0]
	if mc.Command[0] != "/workspace/bin/kueue-optimizer" {
		t.Fatalf("unexpected main container command: %v", mc.Command)
	}
	if mc.SecurityContext == nil || mc.SecurityContext.AllowPrivilegeEscalation == nil || *mc.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("main container must enforce allowPrivilegeEscalation=false")
	}
	envMap := make(map[string]string, len(mc.Env))
	for _, ev := range mc.Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["GOGC"] != "600" || envMap["GOMEMLIMIT"] != "768MiB" {
		t.Fatalf("unexpected small testrunner GC env: GOGC=%q GOMEMLIMIT=%q", envMap["GOGC"], envMap["GOMEMLIMIT"])
	}
	if _, hasCPULim := mc.Resources.Limits[corev1.ResourceCPU]; hasCPULim {
		t.Fatalf("main testrunner container should omit limits.cpu to prevent CFS burst throttling")
	}
}

func TestWriteTarEntriesAndExtractDownloadedArtifacts(t *testing.T) {
	// Test tar staging round-trip (files + directories + permissions).
	tmpSrc := t.TempDir()
	srcFile := filepath.Join(tmpSrc, "infra.json")
	if err := os.WriteFile(srcFile, []byte(`{"eventType":"New"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var stagedBuf bytes.Buffer
	err := writeTarEntries(&stagedBuf, []tarStagingEntry{
		{TarPath: "scenario/infra.json", SourceFile: srcFile, Mode: 0o644},
		{TarPath: "worker-config.json", Data: []byte(`{"isMultiKueue":false}`), Mode: 0o600},
	}, []string{"out/scrape"}, true)
	if err != nil {
		t.Fatalf("writeTarEntries: %v", err)
	}

	gr, err := gzip.NewReader(&stagedBuf)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	seen := map[string]int64{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar.Next: %v", err)
		}
		seen[hdr.Name] = hdr.Mode
	}
	if seen["scenario/infra.json"] != 0o644 {
		t.Fatalf("missing or wrong mode for scenario/infra.json: %v", seen)
	}
	if seen["worker-config.json"] != 0o600 {
		t.Fatalf("missing or wrong mode for worker-config.json: %v", seen)
	}
	if _, ok := seen["out/scrape/"]; !ok {
		t.Fatalf("missing extra dir out/scrape/: %v", seen)
	}

	// Test artifact download extraction (single-cluster scrape + 0600 dictionary + metrics.json + path traversal ignored).
	var outTar bytes.Buffer
	err = writeTarEntries(&outTar, []tarStagingEntry{
		{TarPath: "scrape/infra.json", Data: []byte("infra-data\n"), Mode: 0o644},
		{TarPath: "dict/dictionary", Data: []byte("secret-orig -> hashed\n"), Mode: 0o600},
		{TarPath: "metrics.json", Data: []byte(`{"ok":true}`), Mode: 0o644},
		{TarPath: ".run-complete", Data: []byte("0\n"), Mode: 0o644},
	}, nil, true)
	if err != nil {
		t.Fatalf("writeTarEntries(out): %v", err)
	}

	dstRoot := t.TempDir()
	scrapeDst := filepath.Join(dstRoot, "scrape-out")
	dictDst := filepath.Join(dstRoot, "dict.txt")
	metricsDst := filepath.Join(dstRoot, "metrics.json")

	if err := extractDownloadedArtifacts(&outTar, true, artifactDownloadSpec{
		ScrapeOutputDir:      scrapeDst,
		ScrapeDictionaryFile: dictDst,
		MetricsJSONOut:       metricsDst,
		IsMultiKueue:         false,
	}); err != nil {
		t.Fatalf("extractDownloadedArtifacts: %v", err)
	}

	gotInfra, err := os.ReadFile(filepath.Join(scrapeDst, "infra.json"))
	if err != nil || string(gotInfra) != "infra-data\n" {
		t.Fatalf("unexpected extracted infra.json: %q err=%v", string(gotInfra), err)
	}
	dictInfo, err := os.Stat(dictDst)
	if err != nil {
		t.Fatalf("stat dict: %v", err)
	}
	if dictInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected dictionary mode 0600, got %#o", dictInfo.Mode().Perm())
	}
	gotMetrics, err := os.ReadFile(metricsDst)
	if err != nil || string(gotMetrics) != `{"ok":true}` {
		t.Fatalf("unexpected extracted metrics.json: %q err=%v", string(gotMetrics), err)
	}
}

func TestArtifactSentinelWriterStripsSentinelAcrossChunks(t *testing.T) {
	var out bytes.Buffer
	w := newArtifactSentinelWriter(&out, inClusterArtifactsSentinel)

	chunks := []string{
		"line 1\n",
		"line 2 without newline ",
		"continued\n",
		"__KUEUE_OPTIMIZER_",
		"ARTIFACTS_READY__\n",
		"trailing line\n",
		"__KUEUE_OPTIMIZER_WORKER_",
		"EXITED__:0\n",
	}
	for _, c := range chunks {
		if _, err := w.Write([]byte(c)); err != nil {
			t.Fatalf("Write(%q): %v", c, err)
		}
	}
	w.Flush()

	if !w.IsReady() {
		t.Fatalf("expected sentinel writer to fire Ready()")
	}
	select {
	case <-w.Ready():
	default:
		t.Fatalf("expected Ready() channel to be closed")
	}
	select {
	case <-w.Exited():
	default:
		t.Fatalf("expected Exited() channel to be closed")
	}
	if code, ok := w.ExitCode(); !ok || code != 0 {
		t.Fatalf("ExitCode() = (%d, %v), want (0, true)", code, ok)
	}
	want := "line 1\nline 2 without newline continued\ntrailing line\n"
	if out.String() != want {
		t.Fatalf("filtered stdout mismatch:\ngot:  %q\nwant: %q", out.String(), want)
	}
}

func TestValidateSinglePodFlag(t *testing.T) {
	opts := DefaultTestrunnerOptionsWithEnv(nil)
	if opts.SinglePod {
		t.Fatalf("SinglePod must default to false (opt-in)")
	}
	if err := ValidateTestrunnerFlags(opts, false); err != nil {
		t.Fatalf("default options should validate cleanly: %v", err)
	}
	opts.SinglePod = true
	if err := ValidateTestrunnerFlags(opts, false); err != nil {
		t.Fatalf("--single-pod on single-cluster should validate cleanly: %v", err)
	}
	if err := ValidateTestrunnerFlags(opts, true); err == nil {
		t.Fatalf("expected error for --single-pod on MultiKueue scenario")
	}
}

func TestMultiKueueLeakReportExtractionAndDotRunCompleteSkip(t *testing.T) {
	var outTar bytes.Buffer
	gw := gzip.NewWriter(&outTar)
	tw := tar.NewWriter(gw)
	writeEntry := func(name, content string, mode int64) {
		t.Helper()
		hdr := &tar.Header{Name: name, Mode: mode, Size: int64(len(content)), Typeflag: tar.TypeReg}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	writeEntry("./.run-complete", "0\n", 0o644)
	writeEntry("./.exit-code", "0\n", 0o644)
	writeEntry("./leak-reports/leak-report.management", "mgr leaks: 0\n", 0o644)
	writeEntry("./leak-reports/leak-report.worker-01", "w1 leaks: 0\n", 0o644)
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}

	dstRoot := t.TempDir()
	baseLeak := filepath.Join(dstRoot, "leaks.txt")
	if err := extractDownloadedArtifacts(&outTar, true, artifactDownloadSpec{
		ScrapeLeakReportFile: baseLeak,
		IsMultiKueue:         true,
	}); err != nil {
		t.Fatalf("extractDownloadedArtifacts(multikueue leak reports): %v", err)
	}
	for cluster, want := range map[string]string{
		"management": "mgr leaks: 0\n",
		"worker-01":  "w1 leaks: 0\n",
	} {
		p := filepath.Join(dstRoot, "leaks."+cluster+".txt")
		got, err := os.ReadFile(p)
		if err != nil || string(got) != want {
			t.Fatalf("leak report %s: got %q err=%v, want %q", p, string(got), err, want)
		}
	}
	// ./.run-complete must not be written anywhere in dstRoot.
	if _, err := os.Stat(filepath.Join(dstRoot, ".run-complete")); err == nil {
		t.Fatalf("unexpected .run-complete written to host")
	}
}

func TestWaitForInClusterRunnerCompletionDetectsDeletionUIDAndRestart(t *testing.T) {
	if got := inClusterWaitBudget(ptr.To(300.0), ""); got != 20*time.Minute {
		t.Errorf("inClusterWaitBudget(300s) = %s, want 20m floor", got)
	}
	if got := inClusterWaitBudget(ptr.To(300.0), "30m"); got != 45*time.Minute {
		t.Errorf("inClusterWaitBudget(duration=30m) = %s, want 45m", got)
	}

	// 1. Single-pod container restart (e.g. OOMKilled) fails fast immediately on log drop.
	csRestart := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-chamber-1", Namespace: "ch-1", UID: types.UID("uid-1")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         inClusterMainContainerName,
				RestartCount: 1,
				State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"},
				},
			}},
		},
	})
	hostRestart := k8sclient.NewHostClientFromClients(nil, csRestart, nil)
	code, err := waitForInClusterRunnerCompletion(
		context.Background(), hostRestart, "ch-1", "kwok-chamber-1",
		true, types.UID("uid-1"), 0, 5*time.Minute,
		false, nil, nil, io.Discard, io.Discard,
	)
	if code != 1 || err == nil || !strings.Contains(err.Error(), "restarted during replay") || !strings.Contains(err.Error(), "OOMKilled") {
		t.Fatalf("expected fast fail on single-pod restart, got code=%d err=%v", code, err)
	}

	// 2. Replaced Pod (UID changed) fails fast immediately.
	csUID := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-chamber-1", Namespace: "ch-1", UID: types.UID("uid-2")},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	})
	hostUID := k8sclient.NewHostClientFromClients(nil, csUID, nil)
	code, err = waitForInClusterRunnerCompletion(
		context.Background(), hostUID, "ch-1", "kwok-chamber-1",
		true, types.UID("uid-1"), 0, 5*time.Minute,
		false, nil, nil, io.Discard, io.Discard,
	)
	if code != 1 || err == nil || !strings.Contains(err.Error(), "was replaced") {
		t.Fatalf("expected fast fail on Pod UID replacement, got code=%d err=%v", code, err)
	}

	// 3. Deleted Pod fails fast immediately.
	hostGone := k8sclient.NewHostClientFromClients(nil, fake.NewSimpleClientset(), nil)
	code, err = waitForInClusterRunnerCompletion(
		context.Background(), hostGone, "ch-1", "kwok-chamber-1",
		true, types.UID("uid-1"), 0, 5*time.Minute,
		false, nil, nil, io.Discard, io.Discard,
	)
	if code != 1 || err == nil || !strings.Contains(err.Error(), "disappeared") {
		t.Fatalf("expected fast fail on deleted Pod, got code=%d err=%v", code, err)
	}

	// 4. Multi-pod clean termination returns exit code 0.
	csDone := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-1", Namespace: "ch-1", UID: types.UID("uid-r1")},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  inClusterMainContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}},
			}},
		},
	})
	hostDone := k8sclient.NewHostClientFromClients(nil, csDone, nil)
	code, err = waitForInClusterRunnerCompletion(
		context.Background(), hostDone, "ch-1", "runner-1",
		false, types.UID("uid-r1"), 0, 5*time.Minute,
		false, nil, nil, io.Discard, io.Discard,
	)
	if code != 0 || err != nil {
		t.Fatalf("expected clean exit 0 on terminated multi-pod runner, got code=%d err=%v", code, err)
	}
}

func TestInitContainerSucceededAfterMarkerUploadRace(t *testing.T) {
	// If stage-files already exited 0, the upload marker was observed even if the exec session got SIGKILL (137).
	csOK := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-1", Namespace: "ch-1"},
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:  inClusterInitContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}},
			}},
		},
	})
	if !initContainerSucceededAfterMarkerUpload(context.Background(), k8sclient.NewHostClientFromClients(nil, csOK, nil), "ch-1", "runner-1", time.Second) {
		t.Fatal("expected initContainerSucceededAfterMarkerUpload=true when stage-files exited 0")
	}

	// Non-zero exit must NOT be treated as success.
	csFail := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-1", Namespace: "ch-1"},
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:  inClusterInitContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
			}},
		},
	})
	if initContainerSucceededAfterMarkerUpload(context.Background(), k8sclient.NewHostClientFromClients(nil, csFail, nil), "ch-1", "runner-1", time.Second) {
		t.Fatal("expected initContainerSucceededAfterMarkerUpload=false when stage-files exited 137")
	}
}
