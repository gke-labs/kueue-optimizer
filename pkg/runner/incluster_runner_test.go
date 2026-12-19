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
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestBuildInClusterTestrunnerPodSpec(t *testing.T) {
	pod := buildInClusterTestrunnerPod("chamber-01", "kueue-optimizer-testrunner-abcd1234", "", "small")
	if pod.Namespace != "chamber-01" || pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("unexpected pod metadata/restartPolicy: %+v", pod.ObjectMeta)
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
	want := "line 1\nline 2 without newline continued\ntrailing line\n"
	if out.String() != want {
		t.Fatalf("filtered stdout mismatch:\ngot:  %q\nwant: %q", out.String(), want)
	}
}

func TestValidateExecutionModeFlag(t *testing.T) {
	opts := DefaultTestrunnerOptionsWithEnv(nil)
	if opts.ExecutionMode != ExecutionModeInCluster {
		t.Fatalf("default ExecutionMode = %q, want %q", opts.ExecutionMode, ExecutionModeInCluster)
	}
	if err := ValidateTestrunnerFlags(opts, false); err != nil {
		t.Fatalf("default options should validate cleanly: %v", err)
	}
	opts.ExecutionMode = ExecutionModeLocal
	if err := ValidateTestrunnerFlags(opts, false); err != nil {
		t.Fatalf("local mode should validate cleanly: %v", err)
	}
	opts.ExecutionMode = "bogus"
	if err := ValidateTestrunnerFlags(opts, false); err == nil {
		t.Fatalf("expected error for bogus ExecutionMode")
	}
}
