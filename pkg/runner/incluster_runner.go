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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// DefaultInClusterRunnerImage is the pinned utility image already cached on chamber nodes.
	DefaultInClusterRunnerImage = "mirror.gcr.io/library/busybox:1.37@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028"

	inClusterServiceAccountName = "kueue-optimizer-testrunner"
	inClusterInitContainerName  = "stage-files"
	inClusterMainContainerName  = "testrunner"
	inClusterWorkspaceDir       = "/workspace"
	inClusterUploadDoneFile     = "test-upload-complete"
	inClusterDownloadDoneFile   = "test-download-complete"
	inClusterRunDoneRelPath     = "out/.run-complete"
	inClusterWorkerConfigPath   = "/workspace/worker-config.json"
	inClusterArtifactsSentinel  = "__KUEUE_OPTIMIZER_ARTIFACTS_READY__"
	inClusterWorkerExitedPrefix = "__KUEUE_OPTIMIZER_WORKER_EXITED__:"
	inClusterDownloadWaitLimit  = 5 * time.Minute
)

func (o TestrunnerOptions) effectiveRunnerImage() string {
	img := strings.TrimSpace(o.RunnerImage)
	if img == "" {
		return DefaultInClusterRunnerImage
	}
	return img
}

// InClusterWorkerConfig is serialized into /workspace/worker-config.json (mode 0600, emptyDir)
// so the in-cluster worker receives structured options without storing secrets or complex flags in etcd.
type InClusterWorkerConfig struct {
	Options                  TestrunnerOptions `json:"options"`
	IsMultiKueue             bool              `json:"isMultiKueue"`
	WaitForDownload          bool              `json:"waitForDownload"`
	WorkerPKIDirs            map[string]string `json:"workerPKIDirs,omitempty"`
	WorkerExternalKubeconfig map[string]string `json:"workerExternalKubeconfigs,omitempty"`
	AutoScrapePlannedSec     *float64          `json:"autoScrapePlannedSec,omitempty"`
	ResolvedScrapeInterval   string            `json:"resolvedScrapeInterval,omitempty"`
	HostRegistryPort         int               `json:"hostRegistryPort,omitempty"`
	InSinglePodContainer     bool              `json:"inSinglePodContainer,omitempty"`
}

type tarStagingEntry struct {
	TarPath    string
	SourceFile string
	Data       []byte
	Mode       int64
}

type artifactDownloadSpec struct {
	ScrapeOutputDir      string
	ScrapeDictionaryFile string
	ScrapeLeakReportFile string
	MetricsJSONOut       string
	PprofDir             string
	IsMultiKueue         bool
}

func randomPodSuffix() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano()&0xffffffff)
	}
	return hex.EncodeToString(b[:])
}

// buildInClusterTestrunnerPod builds a Restricted-PSS Pod whose initContainer waits for
// /workspace/test-upload-complete in ephemeral container temporary storage (emptyDir: {}, never a PVC).
// When targetArch is non-empty, kubernetes.io/arch is pinned so the Pod lands on a node matching
// the staged static Linux binary on mixed-architecture clusters.
func buildInClusterTestrunnerPod(ns, podName, runnerImage, resourceProfile, targetArch string) *corev1.Pod {
	if strings.TrimSpace(runnerImage) == "" {
		runnerImage = DefaultInClusterRunnerImage
	}
	mainCPUReq, mainMemReq := "250m", "256Mi"
	mainMemLim, mainGoMemLim := "4Gi", "1536MiB"
	if strings.EqualFold(strings.TrimSpace(resourceProfile), "small") {
		mainCPUReq, mainMemReq = "100m", "128Mi"
		mainMemLim, mainGoMemLim = "2Gi", "768MiB"
	}

	restrictedContainerSC := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}

	var nodeSelector map[string]string
	if arch := strings.TrimSpace(targetArch); arch != "" {
		nodeSelector = map[string]string{"kubernetes.io/arch": arch}
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: ns,
			Annotations: map[string]string{
				"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
			},
			Labels: map[string]string{
				"app.kubernetes.io/name":          inClusterServiceAccountName,
				"app.kubernetes.io/part-of":       schema.ChamberPartOfLabelValue,
				"kueue-optimizer.gke.io/workload": "testrunner",
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			ServiceAccountName:            inClusterServiceAccountName,
			AutomountServiceAccountToken:  ptr.To(true),
			TerminationGracePeriodSeconds: ptr.To(int64(20)),
			NodeSelector:                  nodeSelector,
			Affinity: &corev1.Affinity{
				PodAntiAffinity: &corev1.PodAntiAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
						{
							Weight: 80,
							PodAffinityTerm: corev1.PodAffinityTerm{
								TopologyKey:       "kubernetes.io/hostname",
								NamespaceSelector: &metav1.LabelSelector{},
								LabelSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										"app.kubernetes.io/component": "kueue-controller-manager",
										"app.kubernetes.io/part-of":   schema.ChamberPartOfLabelValue,
									},
								},
							},
						},
					},
				},
			},
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: ptr.To(true),
				RunAsUser:    ptr.To(int64(65532)),
				RunAsGroup:   ptr.To(int64(65532)),
				FSGroup:      ptr.To(int64(65532)),
				SeccompProfile: &corev1.SeccompProfile{
					Type: corev1.SeccompProfileTypeRuntimeDefault,
				},
			},
			InitContainers: []corev1.Container{
				{
					Name:            inClusterInitContainerName,
					Image:           runnerImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command: []string{
						"/bin/sh",
						"-c",
						// Sleep briefly after observing the upload marker so the exec process that created it
						// exits cleanly before PID 1 exits and the container runtime SIGKILLs the PID namespace.
						fmt.Sprintf("until [ -f %s/%s ]; do sleep 1; done; sleep 1", inClusterWorkspaceDir, inClusterUploadDoneFile),
					},
					SecurityContext: restrictedContainerSC.DeepCopy(),
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("25m"),
							corev1.ResourceMemory: resource.MustParse("32Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("500m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "workspace", MountPath: inClusterWorkspaceDir},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:            inClusterMainContainerName,
					Image:           runnerImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{inClusterWorkspaceDir + "/bin/kueue-optimizer"},
					Args: []string{
						"testrunner",
						"--in-cluster-worker",
						"--in-cluster-config=" + inClusterWorkerConfigPath,
					},
					Env: []corev1.EnvVar{
						{Name: "TMPDIR", Value: "/tmp"},
						{Name: "HOME", Value: "/tmp"},
						{Name: "KUEUE_OPTIMIZER_ROOT", Value: inClusterWorkspaceDir},
						{Name: "GOGC", Value: "600"},
						{Name: "GOMEMLIMIT", Value: mainGoMemLim},
					},
					SecurityContext: restrictedContainerSC.DeepCopy(),
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse(mainCPUReq),
							corev1.ResourceMemory: resource.MustParse(mainMemReq),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse(mainMemLim),
						},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "workspace", MountPath: inClusterWorkspaceDir},
						{Name: "tmp", MountPath: "/tmp"},
						{Name: "pki", MountPath: "/etc/kubernetes/pki", ReadOnly: true},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "workspace",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{},
					},
				},
				{
					Name: "tmp",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{},
					},
				},
				{
					Name: "pki",
					VolumeSource: corev1.VolumeSource{
						Secret: &corev1.SecretVolumeSource{
							SecretName:  "kwok-pki",
							DefaultMode: ptr.To(int32(0o440)),
						},
					},
				},
			},
		},
	}
}

func writeTarEntries(w io.Writer, entries []tarStagingEntry, extraDirs []string, gzipped bool) error {
	var tw *tar.Writer
	var gw *gzip.Writer
	if gzipped {
		gw = gzip.NewWriter(w)
		tw = tar.NewWriter(gw)
	} else {
		tw = tar.NewWriter(w)
	}

	now := time.Now().UTC()
	createdDirs := map[string]bool{"": true, ".": true}
	ensureDir := func(dir string) error {
		clean := path.Clean(strings.TrimLeft(dir, "/"))
		if createdDirs[clean] {
			return nil
		}
		parts := strings.Split(clean, "/")
		cur := ""
		for _, p := range parts {
			if p == "" || p == "." {
				continue
			}
			if cur == "" {
				cur = p
			} else {
				cur = cur + "/" + p
			}
			if createdDirs[cur] {
				continue
			}
			if err := tw.WriteHeader(&tar.Header{
				Name:     cur + "/",
				Mode:     0o755,
				Typeflag: tar.TypeDir,
				ModTime:  now,
			}); err != nil {
				return err
			}
			createdDirs[cur] = true
		}
		return nil
	}

	for _, d := range extraDirs {
		if err := ensureDir(d); err != nil {
			return err
		}
	}

	for _, e := range entries {
		cleanTarget := path.Clean(strings.TrimLeft(e.TarPath, "/"))
		if cleanTarget == "." || cleanTarget == "" || strings.HasPrefix(cleanTarget, "..") {
			return fmt.Errorf("invalid staging tar path %q", e.TarPath)
		}
		if dir := path.Dir(cleanTarget); dir != "." && dir != "" {
			if err := ensureDir(dir); err != nil {
				return err
			}
		}
		mode := e.Mode
		if mode == 0 {
			mode = 0o644
		}
		if e.SourceFile != "" {
			f, err := os.Open(e.SourceFile)
			if err != nil {
				return fmt.Errorf("open staged file %q: %w", e.SourceFile, err)
			}
			info, statErr := f.Stat()
			if statErr != nil {
				_ = f.Close()
				return fmt.Errorf("stat staged file %q: %w", e.SourceFile, statErr)
			}
			if err := tw.WriteHeader(&tar.Header{
				Name:     cleanTarget,
				Mode:     mode,
				Size:     info.Size(),
				Typeflag: tar.TypeReg,
				ModTime:  now,
			}); err != nil {
				_ = f.Close()
				return err
			}
			if _, err := io.Copy(tw, f); err != nil {
				_ = f.Close()
				return fmt.Errorf("copy staged file %q: %w", e.SourceFile, err)
			}
			_ = f.Close()
		} else {
			if err := tw.WriteHeader(&tar.Header{
				Name:     cleanTarget,
				Mode:     mode,
				Size:     int64(len(e.Data)),
				Typeflag: tar.TypeReg,
				ModTime:  now,
			}); err != nil {
				return err
			}
			if len(e.Data) > 0 {
				if _, err := tw.Write(e.Data); err != nil {
					return err
				}
			}
		}
	}

	if err := tw.Close(); err != nil {
		return err
	}
	if gw != nil {
		return gw.Close()
	}
	return nil
}

func uploadStagedEntriesToPod(
	ctx context.Context,
	host *k8sclient.HostClient,
	ns, podName, container, destDir string,
	entries []tarStagingEntry,
	extraDirs []string,
	gzipped bool,
) error {
	pr, pw := io.Pipe()
	writeErrCh := make(chan error, 1)
	go func() {
		err := writeTarEntries(pw, entries, extraDirs, gzipped)
		_ = pw.CloseWithError(err)
		writeErrCh <- err
	}()
	uploadErr := host.UploadTarToPod(ctx, ns, podName, container, destDir, pr, gzipped)
	_ = pr.Close()
	writeErr := <-writeErrCh
	if uploadErr != nil {
		return uploadErr
	}
	return writeErr
}

func uploadMarkerFileToPod(ctx context.Context, host *k8sclient.HostClient, ns, podName, container, destDir, filename string) error {
	target := path.Join(destDir, filename)
	var errBuf bytes.Buffer
	// Write via atomic rename with no stdin stream so exec exits immediately without waiting on tar EOF.
	err := host.ExecInPodStream(
		ctx, ns, podName, container,
		[]string{"/bin/sh", "-c", `tmp="$1.tmp.$$"; : > "$tmp" && mv -f "$tmp" "$1"`, "_", target},
		nil, io.Discard, &errBuf,
	)
	if err != nil {
		if msg := strings.TrimSpace(errBuf.String()); msg != "" {
			return fmt.Errorf("create marker %s in %s/%s (%s): %w: %s", target, ns, podName, container, err, msg)
		}
		return fmt.Errorf("create marker %s in %s/%s (%s): %w", target, ns, podName, container, err)
	}
	return nil
}

// initContainerSucceededAfterMarkerUpload reports whether stage-files has already terminated
// with exit code 0 (proving it observed /workspace/test-upload-complete even if PID 1 exiting
// sent SIGKILL / exit 137 to the marker-creation exec session during container teardown).
func initContainerSucceededAfterMarkerUpload(ctx context.Context, host *k8sclient.HostClient, ns, podName string, timeout time.Duration) bool {
	if host == nil {
		return false
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for {
		checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		pod, err := host.GetPod(checkCtx, ns, podName)
		cancel()
		if err == nil && pod != nil {
			for _, cs := range pod.Status.InitContainerStatuses {
				if cs.Name != inClusterInitContainerName {
					continue
				}
				if cs.State.Terminated != nil {
					return cs.State.Terminated.ExitCode == 0
				}
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		if err := schema.SleepContext(ctx, 200*time.Millisecond); err != nil {
			return false
		}
	}
}

func extractDownloadedArtifacts(tarStream io.Reader, gzipped bool, spec artifactDownloadSpec) error {
	reader := tarStream
	if gzipped {
		gr, err := gzip.NewReader(tarStream)
		if err != nil {
			return fmt.Errorf("open gzipped artifact archive: %w", err)
		}
		defer gr.Close()
		reader = gr
	}

	if strings.TrimSpace(spec.ScrapeOutputDir) != "" {
		absScrape, err := filepath.Abs(spec.ScrapeOutputDir)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(absScrape, 0o755); err != nil {
			return fmt.Errorf("create scrape output dir %q: %w", absScrape, err)
		}
		if !spec.IsMultiKueue {
			for _, stale := range ScraperOutputFiles {
				_ = os.Remove(filepath.Join(absScrape, stale))
			}
		}
	}

	tr := tar.NewReader(reader)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read downloaded artifact tar: %w", err)
		}
		clean := path.Clean(hdr.Name)
		if clean == "" || clean == "." || strings.HasPrefix(clean, "/") || strings.HasPrefix(clean, "..") || strings.Contains(clean, "/../") {
			continue
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if clean == ".run-complete" || clean == ".exit-code" {
			continue
		}

		var dstPath string
		var fileMode os.FileMode = 0o644

		switch {
		case clean == "metrics.json" && strings.TrimSpace(spec.MetricsJSONOut) != "":
			absPath, err := filepath.Abs(spec.MetricsJSONOut)
			if err != nil {
				return err
			}
			dstPath = absPath
		case strings.HasPrefix(clean, "scrape/") && strings.TrimSpace(spec.ScrapeOutputDir) != "":
			rel := strings.TrimPrefix(clean, "scrape/")
			if rel == "" || strings.HasPrefix(rel, "..") {
				continue
			}
			absRoot, err := filepath.Abs(spec.ScrapeOutputDir)
			if err != nil {
				return err
			}
			dstPath = filepath.Join(absRoot, filepath.FromSlash(rel))
		case strings.HasPrefix(clean, "pprof/") && strings.TrimSpace(spec.PprofDir) != "":
			rel := strings.TrimPrefix(clean, "pprof/")
			if rel == "" || strings.HasPrefix(rel, "..") {
				continue
			}
			absRoot, err := filepath.Abs(spec.PprofDir)
			if err != nil {
				return err
			}
			dstPath = filepath.Join(absRoot, filepath.FromSlash(rel))
		case !spec.IsMultiKueue && clean == "leak-report.txt" && strings.TrimSpace(spec.ScrapeLeakReportFile) != "":
			absPath, err := filepath.Abs(spec.ScrapeLeakReportFile)
			if err != nil {
				return err
			}
			dstPath = absPath
		case spec.IsMultiKueue && strings.HasPrefix(clean, "leak-reports/") && strings.TrimSpace(spec.ScrapeLeakReportFile) != "":
			base := path.Base(clean)
			if !strings.HasPrefix(base, "leak-report.") {
				continue
			}
			clusterKey := strings.TrimPrefix(base, "leak-report.")
			if clusterKey == "" {
				continue
			}
			derived, err := MultiKueueClusterLeakReportPath(spec.ScrapeLeakReportFile, clusterKey)
			if err != nil {
				return err
			}
			dstPath = derived
		case strings.HasPrefix(clean, "dict/") && strings.TrimSpace(spec.ScrapeDictionaryFile) != "":
			base := path.Base(clean)
			fileMode = 0o600
			if !spec.IsMultiKueue && base == "dictionary" {
				absDict, err := filepath.Abs(spec.ScrapeDictionaryFile)
				if err != nil {
					return err
				}
				dstPath = absDict
			} else if spec.IsMultiKueue && strings.HasPrefix(base, "dictionary.") {
				clusterKey := strings.TrimPrefix(base, "dictionary.")
				if clusterKey == "" {
					continue
				}
				derived, err := MultiKueueClusterDictionaryPath(spec.ScrapeDictionaryFile, clusterKey)
				if err != nil {
					return err
				}
				dstPath = derived
			}
		}

		if dstPath == "" {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return fmt.Errorf("create output parent dir for %q: %w", dstPath, err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return fmt.Errorf("read artifact %q from tar: %w", clean, err)
		}
		if err := chamber.WriteFileMode(dstPath, data, fileMode); err != nil {
			return fmt.Errorf("write artifact %q: %w", dstPath, err)
		}
	}
	return nil
}

// artifactSentinelWriter forwards pod logs to dst in real time while intercepting the internal
// artifacts-ready and worker-exited sentinel lines without printing them to user stdout.
type artifactSentinelWriter struct {
	mu        sync.Mutex
	dst       io.Writer
	sentinel  string
	lineBuf   bytes.Buffer
	readyCh   chan struct{}
	readyOnce sync.Once
	isReady   bool
	exitCh    chan struct{}
	exitOnce  sync.Once
	exited    bool
	exitCode  int
}

func newArtifactSentinelWriter(dst io.Writer, sentinel string) *artifactSentinelWriter {
	if dst == nil {
		dst = io.Discard
	}
	return &artifactSentinelWriter{
		dst:      dst,
		sentinel: sentinel,
		readyCh:  make(chan struct{}),
		exitCh:   make(chan struct{}),
	}
}

func (w *artifactSentinelWriter) Ready() <-chan struct{}  { return w.readyCh }
func (w *artifactSentinelWriter) Exited() <-chan struct{} { return w.exitCh }

func (w *artifactSentinelWriter) IsReady() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.isReady
}

func (w *artifactSentinelWriter) ExitCode() (int, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.exitCode, w.exited
}

func (w *artifactSentinelWriter) markReady() {
	w.isReady = true
	w.readyOnce.Do(func() { close(w.readyCh) })
}

func (w *artifactSentinelWriter) markExited(code int) {
	w.exitCode = code
	w.exited = true
	w.exitOnce.Do(func() { close(w.exitCh) })
}

func (w *artifactSentinelWriter) handleSentinelLine(line string) bool {
	if line == w.sentinel {
		w.markReady()
		return true
	}
	if strings.HasPrefix(line, inClusterWorkerExitedPrefix) {
		raw := strings.TrimSpace(strings.TrimPrefix(line, inClusterWorkerExitedPrefix))
		code, err := strconv.Atoi(raw)
		if err != nil {
			code = 1
		}
		w.markExited(code)
		return true
	}
	return false
}

func (w *artifactSentinelWriter) isPartialSentinel(partial string) bool {
	if partial == "" {
		return false
	}
	return strings.HasPrefix(w.sentinel, partial) ||
		strings.HasPrefix(inClusterWorkerExitedPrefix, partial) ||
		strings.HasPrefix(partial, inClusterWorkerExitedPrefix)
}

func (w *artifactSentinelWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	total := len(p)
	for len(p) > 0 {
		idx := bytes.IndexByte(p, '\n')
		if idx >= 0 {
			w.lineBuf.Write(p[:idx])
			line := strings.TrimSuffix(w.lineBuf.String(), "\r")
			w.lineBuf.Reset()
			p = p[idx+1:]
			if w.handleSentinelLine(line) {
				continue
			}
			if _, err := w.dst.Write([]byte(line + "\n")); err != nil {
				return total, err
			}
			continue
		}
		w.lineBuf.Write(p)
		p = nil
		partial := strings.TrimSuffix(w.lineBuf.String(), "\r")
		if partial != "" && !w.isPartialSentinel(partial) {
			if _, err := w.dst.Write(w.lineBuf.Bytes()); err != nil {
				return total, err
			}
			w.lineBuf.Reset()
		}
	}
	return total, nil
}

func (w *artifactSentinelWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lineBuf.Len() == 0 {
		return
	}
	line := strings.TrimSuffix(w.lineBuf.String(), "\r")
	if !w.handleSentinelLine(line) {
		_, _ = w.dst.Write(w.lineBuf.Bytes())
	}
	w.lineBuf.Reset()
}

func appendDeployStagingEntries(entries *[]tarStagingEntry, deployDir string) error {
	if strings.TrimSpace(deployDir) == "" {
		return errors.New("deploy directory must be non-empty when staging in-cluster testrunner")
	}
	*entries = append(*entries, tarStagingEntry{
		TarPath: "deploy/base/kustomization.yaml",
		Data:    []byte("apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\n"),
		Mode:    0o644,
	})
	stagesPath := filepath.Join(deployDir, "base", "manifests", "kwok-stages.yaml")
	if _, err := os.Stat(stagesPath); err != nil {
		return fmt.Errorf("missing %q for in-cluster staging: %w", stagesPath, err)
	}
	*entries = append(*entries, tarStagingEntry{
		TarPath:    "deploy/base/manifests/kwok-stages.yaml",
		SourceFile: stagesPath,
		Mode:       0o644,
	})
	nodesPath := filepath.Join(deployDir, "base", "manifests", "kwok-nodes.yaml")
	if info, err := os.Stat(nodesPath); err == nil && !info.IsDir() {
		*entries = append(*entries, tarStagingEntry{
			TarPath:    "deploy/base/manifests/kwok-nodes.yaml",
			SourceFile: nodesPath,
			Mode:       0o644,
		})
	}
	return nil
}

func appendScenarioFileIfPresent(entries *[]tarStagingEntry, srcPath, tarPath string, required bool) error {
	if strings.TrimSpace(srcPath) == "" {
		if required {
			return fmt.Errorf("missing required scenario file for %s", tarPath)
		}
		return nil
	}
	info, err := os.Stat(srcPath)
	if err != nil || info.IsDir() {
		if required {
			return fmt.Errorf("scenario file %q not found", srcPath)
		}
		return nil
	}
	*entries = append(*entries, tarStagingEntry{
		TarPath:    tarPath,
		SourceFile: srcPath,
		Mode:       0o644,
	})
	return nil
}

func stageInterruptedDurationOverrideFile(entries *[]tarStagingEntry, rawOverride string) (string, error) {
	trimmed := strings.TrimSpace(rawOverride)
	if !strings.HasPrefix(trimmed, "@") {
		return rawOverride, nil
	}
	srcPath := strings.TrimSpace(strings.TrimPrefix(trimmed, "@"))
	if srcPath == "" {
		return rawOverride, nil
	}
	absPath, err := filepath.Abs(srcPath)
	if err != nil {
		return "", fmt.Errorf("resolve --interrupted-duration-override file %q: %w", srcPath, err)
	}
	if info, err := os.Stat(absPath); err != nil || info.IsDir() {
		return "", fmt.Errorf("--interrupted-duration-override file %q not found", absPath)
	}
	const relPath = "overrides/interrupted-duration-override.json"
	*entries = append(*entries, tarStagingEntry{
		TarPath:    relPath,
		SourceFile: absPath,
		Mode:       0o644,
	})
	return "@" + inClusterWorkspaceDir + "/" + relPath, nil
}

func resolveHostExecutableAndScraper(
	ctx context.Context,
	host *k8sclient.HostClient,
	opts TestrunnerOptions,
	rootDir string,
	out io.Writer,
) (cliBin, scraperBin, targetArch string, cleanup func(), err error) {
	var cleanups []func()
	cleanupAll := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	targetArch, err = host.GetClusterNodeArch(ctx)
	if err != nil {
		return "", "", "", nil, fmt.Errorf("detect host cluster node architecture: %w", err)
	}
	exePath, _ := os.Executable()
	if eval, evalErr := filepath.EvalSymlinks(exePath); evalErr == nil && eval != "" {
		exePath = eval
	}
	cliBin, cliCleanup, err := prepareStaticLinuxBinary(ctx, "kueue-optimizer", exePath, targetArch, rootDir, "./cmd/kueue-optimizer", out)
	if err != nil {
		return "", "", "", nil, err
	}
	cleanups = append(cleanups, cliCleanup)

	if strings.TrimSpace(opts.ScrapeOutputDir) != "" {
		resolvedScraper, sErr := ResolveScraperBinary(opts.ScraperBin)
		if sErr != nil {
			cleanupAll()
			return "", "", "", nil, sErr
		}
		scraperModDir := ""
		if strings.TrimSpace(rootDir) != "" {
			scraperModDir = filepath.Join(rootDir, "scraper")
		}
		scraperBin, sCleanup, sErr := prepareStaticLinuxBinary(ctx, "cluster-scraper", resolvedScraper, targetArch, scraperModDir, ".", out)
		if sErr != nil {
			cleanupAll()
			return "", "", "", nil, sErr
		}
		cleanups = append(cleanups, sCleanup)
		return cliBin, scraperBin, targetArch, cleanupAll, nil
	}

	return cliBin, "", targetArch, cleanupAll, nil
}

type singlePodRunnerTarget struct {
	PodName         string
	NodeName        string
	PodUID          types.UID
	InitialRestarts int32
}

func findFreshRunningSinglePodChamber(ctx context.Context, host *k8sclient.HostClient, ns string) (singlePodRunnerTarget, bool) {
	listCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	podList, err := host.ListPods(listCtx, ns, "app.kubernetes.io/component=chamber")
	cancel()
	if err != nil || podList == nil {
		return singlePodRunnerTarget{}, false
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == inClusterMainContainerName && cs.State.Running != nil {
				// Confirm the in-pod testrunner container has not already started a prior run
				// (e.g. under --skip-chamber-deploy reuse, fall back to a fresh ephemeral Pod).
				checkCtx, checkCancel := context.WithTimeout(ctx, 10*time.Second)
				alreadyRanErr := host.ExecInPodStream(
					checkCtx, ns, pod.Name, inClusterMainContainerName,
					[]string{"/bin/sh", "-c", "test -f " + inClusterWorkspaceDir + "/.testrunner-started -o -f " + inClusterWorkspaceDir + "/out/.exit-code"},
					nil, io.Discard, io.Discard,
				)
				checkCancel()
				if alreadyRanErr != nil {
					return singlePodRunnerTarget{
						PodName:         pod.Name,
						NodeName:        pod.Spec.NodeName,
						PodUID:          pod.UID,
						InitialRestarts: cs.RestartCount,
					}, true
				}
			}
		}
	}
	return singlePodRunnerTarget{}, false
}

// inClusterWaitBudget computes the maximum wall-clock duration the host waits for an in-cluster
// runner container after a log-stream drop, derived from the planned replay duration plus headroom.
func inClusterWaitBudget(plannedReplaySec *float64, rawDuration string) time.Duration {
	var replaySec float64
	if plannedReplaySec != nil && *plannedReplaySec > 0 {
		replaySec = *plannedReplaySec
	}
	if strings.TrimSpace(rawDuration) != "" {
		if parsed, err := parseDurationFlag(rawDuration, "--duration", 0, false); err == nil && parsed > 0 {
			replaySec = parsed
		}
	}
	if replaySec <= 0 {
		replaySec = 15 * 60
	}
	budget := time.Duration(replaySec*float64(time.Second)) + 15*time.Minute
	if budget < 20*time.Minute {
		budget = 20 * time.Minute
	}
	return budget
}

// stopSinglePodInClusterWorker sends SIGTERM to the running in-cluster worker process inside
// a single-pod chamber's testrunner container (used on Ctrl-C so --no-cleanup does not leave
// the replay running in the background).
func stopSinglePodInClusterWorker(host *k8sclient.HostClient, podNamespace, podName string) {
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	_ = host.ExecInPodStream(
		stopCtx, podNamespace, podName, inClusterMainContainerName,
		[]string{
			"/bin/sh", "-c",
			`for p in /proc/[0-9]*; do if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q -- '--in-cluster-worker'; then kill -TERM "${p#/proc/}" 2>/dev/null || true; fi; done`,
		},
		nil, io.Discard, io.Discard,
	)
}

func makeInClusterDownloadFunc(
	ctx context.Context,
	host *k8sclient.HostClient,
	podNamespace, podName string,
	downloadSpec artifactDownloadSpec,
	out io.Writer,
) func() error {
	return func() error {
		dlCtx, dlCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
		defer dlCancel()
		if out != nil {
			fmt.Fprintf(out, "==> Downloading run artifacts from %s/%s:%s/out...\n", podNamespace, podName, inClusterWorkspaceDir)
		}
		pr, pw := io.Pipe()
		extractErrCh := make(chan error, 1)
		go func() {
			err := extractDownloadedArtifacts(pr, true, downloadSpec)
			_ = pr.Close()
			extractErrCh <- err
		}()
		dlErr := host.DownloadTarFromPod(dlCtx, podNamespace, podName, inClusterMainContainerName, inClusterWorkspaceDir+"/out", pw, true)
		_ = pw.CloseWithError(dlErr)
		extractErr := <-extractErrCh

		// Always signal test-download-complete so the worker finishes promptly even if extraction failed.
		_ = uploadMarkerFileToPod(dlCtx, host, podNamespace, podName, inClusterMainContainerName, inClusterWorkspaceDir, inClusterDownloadDoneFile)

		if dlErr != nil {
			return dlErr
		}
		return extractErr
	}
}

// waitForInClusterRunnerCompletion streams logs from the in-cluster testrunner container,
// handles artifact download sentinels, re-attaches logs on transient drops bounded by waitBudget,
// and detects Pod deletion, UID replacement, or container restarts immediately.
func waitForInClusterRunnerCompletion(
	ctx context.Context,
	host *k8sclient.HostClient,
	podNamespace, podName string,
	singlePod bool,
	initialUID types.UID,
	initialRestarts int32,
	waitBudget time.Duration,
	waitForDownload bool,
	downloadArtifacts func() error,
	onCancel func(),
	out, errOut io.Writer,
) (int, error) {
	if waitBudget <= 0 {
		waitBudget = 20 * time.Minute
	}
	deadline := time.Now().Add(waitBudget)

	readExitCodeFile := func(checkCtx context.Context) (int, bool) {
		var buf bytes.Buffer
		if err := host.ExecInPodStream(checkCtx, podNamespace, podName, inClusterMainContainerName,
			[]string{"cat", inClusterWorkspaceDir + "/out/.exit-code"}, nil, &buf, io.Discard); err != nil {
			return 1, false
		}
		code, err := strconv.Atoi(strings.TrimSpace(buf.String()))
		if err != nil {
			return 1, false
		}
		return code, true
	}

	sentinelWriter := newArtifactSentinelWriter(out, inClusterArtifactsSentinel)
	var (
		downloaded  bool
		downloadErr error
		sinceTime   *metav1.Time
	)

	for {
		if ctx.Err() != nil {
			if onCancel != nil {
				onCancel()
			}
			return 130, nil
		}
		if time.Now().After(deadline) {
			if onCancel != nil {
				onCancel()
			}
			return 1, fmt.Errorf("timed out after %s waiting for in-cluster testrunner completion in %s/%s", waitBudget.Round(time.Second), podNamespace, podName)
		}

		streamSince := sinceTime
		exitedEarly, earlyCode, earlyErr, streamErr := func() (done bool, exitCode int, retErr error, sErr error) {
			logCtx, logCancel := context.WithCancel(ctx)
			defer logCancel()
			logDone := make(chan error, 1)
			go func() {
				err := host.StreamPodLogsSince(logCtx, podNamespace, podName, inClusterMainContainerName, streamSince, sentinelWriter)
				sentinelWriter.Flush()
				logDone <- err
			}()

			for {
				var readyCh <-chan struct{}
				if waitForDownload && !downloaded {
					readyCh = sentinelWriter.Ready()
				}
				var exitCh <-chan struct{}
				if singlePod {
					exitCh = sentinelWriter.Exited()
				}
				select {
				case <-readyCh:
					downloaded = true
					downloadErr = downloadArtifacts()
				case <-exitCh:
					code, _ := sentinelWriter.ExitCode()
					logCancel()
					<-logDone
					if downloadErr != nil {
						return true, 1, fmt.Errorf("download in-cluster testrunner artifacts: %w", downloadErr), nil
					}
					return true, code, nil, nil
				case sErr = <-logDone:
					return false, 0, nil, sErr
				case <-ctx.Done():
					logCancel()
					<-logDone
					if onCancel != nil {
						onCancel()
					}
					return true, 130, nil, nil
				}
			}
		}()
		if exitedEarly {
			return earlyCode, earlyErr
		}

		if ctx.Err() != nil {
			if onCancel != nil {
				onCancel()
			}
			return 130, nil
		}

		// Inspect Pod existence, UID, and container status before deciding whether to re-attach.
		checkCtx, checkCancel := context.WithTimeout(ctx, 15*time.Second)
		podObj, gErr := host.GetPod(checkCtx, podNamespace, podName)
		if gErr != nil {
			checkCancel()
			if apierrors.IsNotFound(gErr) {
				return 1, fmt.Errorf("in-cluster testrunner pod %s/%s disappeared before completion", podNamespace, podName)
			}
			if time.Now().After(deadline) {
				return 1, fmt.Errorf("timed out checking pod %s/%s after log stream drop: %w", podNamespace, podName, gErr)
			}
			if errOut != nil {
				fmt.Fprintf(errOut, "WARNING: log stream dropped and pod check failed (%v); retrying...\n", gErr)
			}
			if err := schema.SleepContext(ctx, 2*time.Second); err != nil {
				if onCancel != nil {
					onCancel()
				}
				return 130, nil
			}
			continue
		}
		if podObj == nil {
			checkCancel()
			return 1, fmt.Errorf("in-cluster testrunner pod %s/%s no longer exists", podNamespace, podName)
		}
		if initialUID != "" && podObj.UID != initialUID {
			checkCancel()
			return 1, fmt.Errorf("in-cluster testrunner pod %s/%s was replaced (UID changed from %s to %s)", podNamespace, podName, initialUID, podObj.UID)
		}

		var mainCS *corev1.ContainerStatus
		for i := range podObj.Status.ContainerStatuses {
			if podObj.Status.ContainerStatuses[i].Name == inClusterMainContainerName {
				mainCS = &podObj.Status.ContainerStatuses[i]
				break
			}
		}

		if !singlePod {
			if mainCS != nil && mainCS.State.Terminated != nil {
				checkCancel()
				if downloadErr != nil {
					return 1, fmt.Errorf("download in-cluster testrunner artifacts: %w", downloadErr)
				}
				term := mainCS.State.Terminated
				if term.ExitCode != 0 && term.Reason != "" && term.Reason != "Error" && errOut != nil {
					fmt.Fprintf(errOut, "ERROR: in-cluster testrunner container terminated (%s: %s)\n", term.Reason, term.Message)
				}
				return int(term.ExitCode), nil
			}
			if podObj.Status.Phase == corev1.PodFailed || podObj.Status.Phase == corev1.PodSucceeded {
				checkCancel()
				if downloadErr != nil {
					return 1, fmt.Errorf("download in-cluster testrunner artifacts: %w", downloadErr)
				}
				if podObj.Status.Phase == corev1.PodSucceeded {
					return 0, nil
				}
				return 1, fmt.Errorf("in-cluster testrunner pod %s/%s entered phase %s", podNamespace, podName, podObj.Status.Phase)
			}
		} else if mainCS != nil {
			if mainCS.RestartCount > initialRestarts {
				checkCancel()
				detail := ""
				if lt := mainCS.LastTerminationState.Terminated; lt != nil {
					detail = fmt.Sprintf(" (last exit=%d reason=%s: %s)", lt.ExitCode, lt.Reason, lt.Message)
				}
				return 1, fmt.Errorf("single-pod testrunner container in %s/%s restarted during replay (restarts=%d -> %d)%s", podNamespace, podName, initialRestarts, mainCS.RestartCount, detail)
			}
			if mainCS.State.Terminated != nil {
				checkCancel()
				term := mainCS.State.Terminated
				return 1, fmt.Errorf("single-pod testrunner container in %s/%s terminated unexpectedly (exit=%d reason=%s: %s)", podNamespace, podName, term.ExitCode, term.Reason, term.Message)
			}
		}

		// Container is still running (or transitioning to terminated): check fallback markers.
		if mainCS != nil && mainCS.State.Running != nil {
			if waitForDownload && !downloaded {
				if execErr := host.ExecInPodStream(checkCtx, podNamespace, podName, inClusterMainContainerName,
					[]string{"test", "-f", inClusterWorkspaceDir + "/" + inClusterRunDoneRelPath}, nil, io.Discard, io.Discard); execErr == nil {
					downloaded = true
					downloadErr = downloadArtifacts()
				}
			}
			if singlePod {
				if code, ok := readExitCodeFile(checkCtx); ok {
					checkCancel()
					if downloadErr != nil {
						return 1, fmt.Errorf("download in-cluster testrunner artifacts: %w", downloadErr)
					}
					return code, nil
				}
			}
		}
		checkCancel()

		// In multi-pod mode, if artifacts were just downloaded (or stream closed cleanly without error),
		// give kubelet a short bounded window to publish State.Terminated before re-attaching logs.
		if !singlePod && (downloaded || streamErr == nil) {
			shortWait := 10 * time.Second
			if downloaded {
				shortWait = 2 * time.Minute
			}
			exitCode, reason, msg, waitErr := host.WaitForPodContainerExit(ctx, podNamespace, podName, inClusterMainContainerName, shortWait)
			if waitErr == nil {
				if downloadErr != nil {
					return 1, fmt.Errorf("download in-cluster testrunner artifacts: %w", downloadErr)
				}
				if exitCode != 0 && reason != "" && reason != "Error" && errOut != nil {
					fmt.Fprintf(errOut, "ERROR: in-cluster testrunner container terminated (%s: %s)\n", reason, msg)
				}
				return int(exitCode), nil
			}
			if ctx.Err() != nil {
				if onCancel != nil {
					onCancel()
				}
				return 130, nil
			}
		}

		if errOut != nil {
			if streamErr != nil {
				fmt.Fprintf(errOut, "WARNING: log stream ended early (%v); re-attaching to %s/%s...\n", streamErr, podNamespace, podName)
			} else {
				fmt.Fprintf(errOut, "WARNING: log stream closed while %s/%s is still running; re-attaching...\n", podNamespace, podName)
			}
		}
		t := metav1.NewTime(time.Now().Add(-1 * time.Second))
		sinceTime = &t
		if err := schema.SleepContext(ctx, 2*time.Second); err != nil {
			if onCancel != nil {
				onCancel()
			}
			return 130, nil
		}
	}
}

func runInClusterSinglePodContainer(
	ctx context.Context,
	host *k8sclient.HostClient,
	podNamespace string,
	target singlePodRunnerTarget,
	waitBudget time.Duration,
	entries []tarStagingEntry,
	extraDirs []string,
	waitForDownload bool,
	downloadSpec artifactDownloadSpec,
	out, errOut io.Writer,
) (int, error) {
	podName := target.PodName
	if out != nil {
		fmt.Fprintf(out, "==> Running in-cluster testrunner inside single-pod chamber %s/%s (node=%s, loopback 127.0.0.1)...\n", podNamespace, podName, target.NodeName)
		fmt.Fprintf(out, "==> Uploading %d staged file(s) to %s/%s:%s and signalling '%s'...\n", len(entries), podNamespace, podName, inClusterWorkspaceDir, inClusterUploadDoneFile)
	}
	if err := uploadStagedEntriesToPod(ctx, host, podNamespace, podName, inClusterMainContainerName, inClusterWorkspaceDir, entries, extraDirs, true); err != nil {
		return 1, err
	}
	if err := uploadMarkerFileToPod(ctx, host, podNamespace, podName, inClusterMainContainerName, inClusterWorkspaceDir, inClusterUploadDoneFile); err != nil {
		return 1, fmt.Errorf("upload %s marker: %w", inClusterUploadDoneFile, err)
	}

	downloadArtifacts := makeInClusterDownloadFunc(ctx, host, podNamespace, podName, downloadSpec, out)
	onCancel := func() {
		stopSinglePodInClusterWorker(host, podNamespace, podName)
	}
	return waitForInClusterRunnerCompletion(
		ctx, host, podNamespace, podName,
		true, target.PodUID, target.InitialRestarts,
		waitBudget, waitForDownload, downloadArtifacts, onCancel,
		out, errOut,
	)
}

func runInClusterTestrunnerPod(
	ctx context.Context,
	host *k8sclient.HostClient,
	podNamespace string,
	workerNamespaces []string,
	opts TestrunnerOptions,
	targetArch string,
	plannedReplaySec *float64,
	entries []tarStagingEntry,
	extraDirs []string,
	waitForDownload bool,
	downloadSpec artifactDownloadSpec,
	deletePodOnExit bool,
	out, errOut io.Writer,
	singlePodTarget ...singlePodRunnerTarget,
) (int, error) {
	if err := host.EnsureTestrunnerRBAC(ctx, podNamespace, workerNamespaces, inClusterServiceAccountName); err != nil {
		return 1, fmt.Errorf("configure RBAC for in-cluster testrunner: %w", err)
	}

	waitBudget := inClusterWaitBudget(plannedReplaySec, opts.Duration)
	if len(workerNamespaces) == 0 && len(singlePodTarget) > 0 && singlePodTarget[0].PodName != "" {
		return runInClusterSinglePodContainer(
			ctx, host, podNamespace, singlePodTarget[0], waitBudget,
			entries, extraDirs, waitForDownload, downloadSpec, out, errOut,
		)
	}

	podName := fmt.Sprintf("kueue-optimizer-testrunner-%s", randomPodSuffix())
	pod := buildInClusterTestrunnerPod(podNamespace, podName, opts.effectiveRunnerImage(), opts.ResourceProfile, targetArch)
	if out != nil {
		fmt.Fprintf(out, "==> Launching in-cluster testrunner pod %s/%s (temporary emptyDir workspace)...\n", podNamespace, podName)
	}
	createdPod, err := host.CreatePod(ctx, podNamespace, pod)
	if err != nil {
		return 1, err
	}
	var podUID types.UID
	if createdPod != nil {
		podUID = createdPod.UID
	}

	podDeleted := false
	deletePod := func(graceSec int64) {
		if podDeleted {
			return
		}
		podDeleted = true
		delCtx, delCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer delCancel()
		_ = host.DeletePod(delCtx, podNamespace, podName, ptr.To(graceSec))
	}
	defer func() {
		if deletePodOnExit {
			deletePod(5)
		}
	}()

	if out != nil {
		fmt.Fprintf(out, "==> Waiting for initContainer '%s' in %s/%s...\n", inClusterInitContainerName, podNamespace, podName)
	}
	if err := host.WaitForInitContainerRunning(ctx, podNamespace, podName, inClusterInitContainerName, 3*time.Minute); err != nil {
		return 1, err
	}

	if out != nil {
		fmt.Fprintf(out, "==> Uploading %d staged file(s) to %s/%s:%s and signalling '%s'...\n", len(entries), podNamespace, podName, inClusterWorkspaceDir, inClusterUploadDoneFile)
	}
	if err := uploadStagedEntriesToPod(ctx, host, podNamespace, podName, inClusterInitContainerName, inClusterWorkspaceDir, entries, extraDirs, true); err != nil {
		return 1, err
	}
	if err := uploadMarkerFileToPod(ctx, host, podNamespace, podName, inClusterInitContainerName, inClusterWorkspaceDir, inClusterUploadDoneFile); err != nil {
		if !initContainerSucceededAfterMarkerUpload(ctx, host, podNamespace, podName, 5*time.Second) {
			return 1, fmt.Errorf("upload %s marker: %w", inClusterUploadDoneFile, err)
		}
	}

	if _, err := host.WaitForContainerStartedOrTerminated(ctx, podNamespace, podName, inClusterMainContainerName, 3*time.Minute); err != nil {
		return 1, err
	}

	downloadArtifacts := makeInClusterDownloadFunc(ctx, host, podNamespace, podName, downloadSpec, out)
	onCancel := func() {
		deletePod(15)
	}
	return waitForInClusterRunnerCompletion(
		ctx, host, podNamespace, podName,
		false, podUID, 0,
		waitBudget, waitForDownload, downloadArtifacts, onCancel,
		out, errOut,
	)
}

func runSingleChamberInClusterHost(
	ctx context.Context,
	opts TestrunnerOptions,
	plan *singleChamberPlan,
	effectiveKueueImg string,
	out, errOut io.Writer,
) (int, error) {
	mgr := plan.Mgr
	bundle := plan.Bundle
	host, err := mgr.EnsureHostClient()
	if err != nil {
		return 1, err
	}

	cliBin, scraperBin, targetArch, binCleanup, err := resolveHostExecutableAndScraper(ctx, host, opts, mgr.RootDir, out)
	if err != nil {
		return 1, err
	}
	defer binCleanup()

	var entries []tarStagingEntry
	entries = append(entries, tarStagingEntry{
		TarPath:    "bin/kueue-optimizer",
		SourceFile: cliBin,
		Mode:       0o755,
	})
	if scraperBin != "" {
		entries = append(entries, tarStagingEntry{
			TarPath:    "bin/cluster-scraper",
			SourceFile: scraperBin,
			Mode:       0o755,
		})
	}

	if err := appendDeployStagingEntries(&entries, mgr.DeployDir); err != nil {
		return 1, err
	}
	if err := appendScenarioFileIfPresent(&entries, bundle.InfraPath, "scenario/infra.json", true); err != nil {
		return 1, err
	}
	if err := appendScenarioFileIfPresent(&entries, bundle.WorkflowsPath, "scenario/workflows.json", true); err != nil {
		return 1, err
	}
	if err := appendScenarioFileIfPresent(&entries, bundle.ExecutionTimePath, "scenario/execution-time.json", false); err != nil {
		return 1, err
	}

	workerOpts := opts
	workerOpts.InClusterWorker = true
	workerOpts.InClusterConfigPath = inClusterWorkerConfigPath
	workerOpts.RootDir = inClusterWorkspaceDir
	workerOpts.DeployDir = inClusterWorkspaceDir + "/deploy"
	workerOpts.HostKubeconfigPath = ""
	workerOpts.DisplayScenarioDir = bundle.ScenarioDir
	workerOpts.ScenarioDir = inClusterWorkspaceDir + "/scenario"
	workerOpts.InfraFile = ""
	workerOpts.WorkflowsFile = ""
	workerOpts.ExecutionTimeFile = ""
	workerOpts.KueueBuildDir = ""
	workerOpts.EffectiveKueueImage = effectiveKueueImg
	workerOpts.ScrapeInterval = plan.ScrapeInterval
	workerOpts.ScrapeIntervalExplicit = true
	workerOpts.RawArgv = nil
	workerOpts.RawArgvParsedByCLI = true

	rewrittenOverride, err := stageInterruptedDurationOverrideFile(&entries, opts.InterruptedDurationOverride)
	if err != nil {
		return 1, err
	}
	workerOpts.InterruptedDurationOverride = rewrittenOverride

	if len(mgr.Extensions) > 0 {
		stagedExtPaths := make([]string, 0, len(mgr.Extensions))
		for idx, ext := range mgr.Extensions {
			files, sErr := chamber.SerializeExtensionFiles(ext)
			if sErr != nil {
				return 1, sErr
			}
			extDir := fmt.Sprintf("extensions/ext-%d", idx)
			keys := schema.SortedKeys(files)
			for _, rel := range keys {
				entries = append(entries, tarStagingEntry{
					TarPath: path.Join(extDir, rel),
					Data:    files[rel],
					Mode:    0o644,
				})
			}
			stagedExtPaths = append(stagedExtPaths, inClusterWorkspaceDir+"/"+path.Join(extDir, "extension.yaml"))
		}
		workerOpts.Extensions = stagedExtPaths
		workerOpts.ExtensionImages = nil
	}

	waitForDownload := false
	extraDirs := []string{"out"}
	if strings.TrimSpace(opts.ScrapeOutputDir) != "" {
		waitForDownload = true
		workerOpts.ScrapeOutputDir = inClusterWorkspaceDir + "/out/scrape"
		workerOpts.ScraperBin = inClusterWorkspaceDir + "/bin/cluster-scraper"
		extraDirs = append(extraDirs, "out/scrape")
		if strings.TrimSpace(opts.ScrapeDictionaryFile) != "" {
			workerOpts.ScrapeDictionaryFile = inClusterWorkspaceDir + "/out/dict/dictionary"
			extraDirs = append(extraDirs, "out/dict")
		}
		if opts.ScrapeHashNames || opts.ScrapeFullAnonymization || opts.ScrapeStrictAnonymization {
			if salt := strings.TrimSpace(os.Getenv(HashSaltEnv)); salt != "" {
				workerOpts.HashSaltOverride = salt
			}
		}
		if strings.TrimSpace(opts.ScrapeLeakReportFile) != "" {
			workerOpts.ScrapeLeakReportFile = inClusterWorkspaceDir + "/out/leak-report.txt"
		}
	}
	if strings.TrimSpace(opts.PprofDir) != "" {
		waitForDownload = true
		workerOpts.PprofDir = inClusterWorkspaceDir + "/out/pprof"
		extraDirs = append(extraDirs, "out/pprof")
	}
	if strings.TrimSpace(opts.MetricsJSONOut) != "" {
		waitForDownload = true
		workerOpts.MetricsJSONOut = inClusterWorkspaceDir + "/out/metrics.json"
	}

	spTarget, inSinglePodCtr := findFreshRunningSinglePodChamber(ctx, host, mgr.ChamberNamespace)
	if inSinglePodCtr {
		workerOpts.SinglePod = true
	}

	cfg := InClusterWorkerConfig{
		Options:                workerOpts,
		IsMultiKueue:           false,
		WaitForDownload:        waitForDownload,
		AutoScrapePlannedSec:   plan.AutoScrapePlannedSec,
		ResolvedScrapeInterval: plan.ScrapeInterval,
		HostRegistryPort:       mgr.EffectiveRegistryPort(),
		InSinglePodContainer:   inSinglePodCtr,
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return 1, fmt.Errorf("marshal in-cluster worker config: %w", err)
	}
	entries = append(entries, tarStagingEntry{
		TarPath: "worker-config.json",
		Data:    cfgBytes,
		Mode:    0o600,
	})

	downloadSpec := artifactDownloadSpec{
		ScrapeOutputDir:      opts.ScrapeOutputDir,
		ScrapeDictionaryFile: opts.ScrapeDictionaryFile,
		ScrapeLeakReportFile: opts.ScrapeLeakReportFile,
		MetricsJSONOut:       opts.MetricsJSONOut,
		PprofDir:             opts.PprofDir,
		IsMultiKueue:         false,
	}
	if inSinglePodCtr {
		return runInClusterTestrunnerPod(
			ctx, host, mgr.ChamberNamespace, nil, opts, targetArch, plan.AutoScrapePlannedSec,
			entries, extraDirs, waitForDownload, downloadSpec,
			opts.NoCleanup, out, errOut, spTarget,
		)
	}
	return runInClusterTestrunnerPod(
		ctx, host, mgr.ChamberNamespace, nil, opts, targetArch, plan.AutoScrapePlannedSec,
		entries, extraDirs, waitForDownload, downloadSpec,
		opts.NoCleanup, out, errOut,
	)
}

func runMultiKueueInClusterHost(
	ctx context.Context,
	opts TestrunnerOptions,
	plan *multiKueueRunPlan,
	federation *chamber.MultiKueueFederation,
	out, errOut io.Writer,
) (int, error) {
	host, err := federation.Manager.EnsureHostClient()
	if err != nil {
		return 1, err
	}
	cliBin, scraperBin, targetArch, binCleanup, err := resolveHostExecutableAndScraper(ctx, host, opts, federation.Manager.RootDir, out)
	if err != nil {
		return 1, err
	}
	defer binCleanup()

	var entries []tarStagingEntry
	entries = append(entries, tarStagingEntry{
		TarPath:    "bin/kueue-optimizer",
		SourceFile: cliBin,
		Mode:       0o755,
	})
	if scraperBin != "" {
		entries = append(entries, tarStagingEntry{
			TarPath:    "bin/cluster-scraper",
			SourceFile: scraperBin,
			Mode:       0o755,
		})
	}
	if err := appendDeployStagingEntries(&entries, federation.Manager.DeployDir); err != nil {
		return 1, err
	}

	mkBundle := plan.MKBundle
	for _, nb := range mkBundle.ClusterBundles() {
		prefix := path.Join("scenario", nb.ClusterKey)
		if err := appendScenarioFileIfPresent(&entries, nb.Bundle.InfraPath, path.Join(prefix, "infra.json"), true); err != nil {
			return 1, err
		}
		if err := appendScenarioFileIfPresent(&entries, nb.Bundle.WorkflowsPath, path.Join(prefix, "workflows.json"), true); err != nil {
			return 1, err
		}
		if err := appendScenarioFileIfPresent(&entries, nb.Bundle.ExecutionTimePath, path.Join(prefix, "execution-time.json"), false); err != nil {
			return 1, err
		}
	}

	workerNamespaces := make([]string, 0, len(federation.Topology.Workers))
	workerPKIDirs := make(map[string]string, len(federation.Topology.Workers))
	workerExtKCs := make(map[string]string, len(federation.Topology.Workers))
	for _, ow := range federation.OrderedWorkers() {
		wName := ow.Spec.ClusterName
		wNS := ow.Spec.ChamberNamespace
		workerNamespaces = append(workerNamespaces, wNS)
		extKC, kcErr := chamber.ExtractWorkerExternalKubeconfig(ctx, ow.Manager, true, false)
		if kcErr != nil {
			return 1, fmt.Errorf("stage worker %q external-kubeconfig for in-cluster testrunner: %w", wName, kcErr)
		}
		relPKIDir := path.Join("pki", wNS)
		relKCPath := path.Join(relPKIDir, "external-kubeconfig")
		entries = append(entries, tarStagingEntry{
			TarPath: relKCPath,
			Data:    []byte(extKC),
			Mode:    0o600,
		})
		workerPKIDirs[wName] = inClusterWorkspaceDir + "/" + relPKIDir
		workerExtKCs[wName] = inClusterWorkspaceDir + "/" + relKCPath
	}

	addrOpts, err := resolveMultiKueueChamberAddressOpts(opts)
	if err != nil {
		return 1, err
	}
	basePortCopy := addrOpts.BasePort
	workerOpts := opts
	workerOpts.InClusterWorker = true
	workerOpts.InClusterConfigPath = inClusterWorkerConfigPath
	workerOpts.RootDir = inClusterWorkspaceDir
	workerOpts.DeployDir = inClusterWorkspaceDir + "/deploy"
	workerOpts.HostKubeconfigPath = ""
	workerOpts.DisplayScenarioDir = mkBundle.ScenarioDir
	workerOpts.ScenarioDir = inClusterWorkspaceDir + "/scenario"
	workerOpts.NamespacePrefix = addrOpts.NamespacePrefix
	workerOpts.BasePort = &basePortCopy
	workerOpts.BasePrometheusPort = addrOpts.BasePrometheusPort
	workerOpts.BaseRegistryPort = addrOpts.BaseRegistryPort
	workerOpts.KueueBuildDir = ""
	workerOpts.ScrapeInterval = plan.ScrapeInterval
	workerOpts.ScrapeIntervalExplicit = true
	workerOpts.RawArgv = nil
	workerOpts.RawArgvParsedByCLI = true

	rewrittenOverride, err := stageInterruptedDurationOverrideFile(&entries, opts.InterruptedDurationOverride)
	if err != nil {
		return 1, err
	}
	workerOpts.InterruptedDurationOverride = rewrittenOverride

	waitForDownload := false
	extraDirs := []string{"out"}
	if strings.TrimSpace(opts.ScrapeOutputDir) != "" {
		waitForDownload = true
		workerOpts.ScrapeOutputDir = inClusterWorkspaceDir + "/out/scrape"
		workerOpts.ScraperBin = inClusterWorkspaceDir + "/bin/cluster-scraper"
		extraDirs = append(extraDirs, "out/scrape")
		if strings.TrimSpace(opts.ScrapeDictionaryFile) != "" {
			workerOpts.ScrapeDictionaryFile = inClusterWorkspaceDir + "/out/dict/dictionary"
			extraDirs = append(extraDirs, "out/dict")
		}
		if strings.TrimSpace(opts.ScrapeLeakReportFile) != "" {
			workerOpts.ScrapeLeakReportFile = inClusterWorkspaceDir + "/out/leak-reports/leak-report"
			extraDirs = append(extraDirs, "out/leak-reports")
		}
		if opts.ScrapeHashNames || opts.ScrapeFullAnonymization || opts.ScrapeStrictAnonymization {
			if salt := strings.TrimSpace(os.Getenv(HashSaltEnv)); salt != "" {
				workerOpts.HashSaltOverride = salt
			}
		}
	}
	if strings.TrimSpace(opts.PprofDir) != "" {
		waitForDownload = true
		workerOpts.PprofDir = inClusterWorkspaceDir + "/out/pprof"
		extraDirs = append(extraDirs, "out/pprof")
	}
	if strings.TrimSpace(opts.MetricsJSONOut) != "" {
		waitForDownload = true
		workerOpts.MetricsJSONOut = inClusterWorkspaceDir + "/out/metrics.json"
	}

	cfg := InClusterWorkerConfig{
		Options:                  workerOpts,
		IsMultiKueue:             true,
		WaitForDownload:          waitForDownload,
		WorkerPKIDirs:            workerPKIDirs,
		WorkerExternalKubeconfig: workerExtKCs,
		AutoScrapePlannedSec:     plan.AutoScrapePlannedSec,
		ResolvedScrapeInterval:   plan.ScrapeInterval,
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return 1, fmt.Errorf("marshal in-cluster MultiKueue worker config: %w", err)
	}
	entries = append(entries, tarStagingEntry{
		TarPath: "worker-config.json",
		Data:    cfgBytes,
		Mode:    0o600,
	})

	downloadSpec := artifactDownloadSpec{
		ScrapeOutputDir:      opts.ScrapeOutputDir,
		ScrapeDictionaryFile: opts.ScrapeDictionaryFile,
		ScrapeLeakReportFile: opts.ScrapeLeakReportFile,
		MetricsJSONOut:       opts.MetricsJSONOut,
		PprofDir:             opts.PprofDir,
		IsMultiKueue:         true,
	}
	return runInClusterTestrunnerPod(
		ctx, host, federation.Topology.ManagerNamespace, workerNamespaces, opts, targetArch, plan.AutoScrapePlannedSec,
		entries, extraDirs, waitForDownload, downloadSpec,
		opts.NoCleanup, out, errOut,
	)
}

func waitForInClusterArtifactDownload(ctx context.Context, workspaceDir string, exitCode int, stdout io.Writer) {
	outDir := filepath.Join(workspaceDir, "out")
	_ = os.MkdirAll(outDir, 0o755)
	_ = os.WriteFile(filepath.Join(workspaceDir, inClusterRunDoneRelPath), []byte(fmt.Sprintf("%d\n", exitCode)), 0o644)

	if stdout != nil {
		_, _ = fmt.Fprintf(stdout, "\n%s\n", inClusterArtifactsSentinel)
	}
	if f, ok := stdout.(*os.File); ok {
		_ = f.Sync()
	}

	doneMarker := filepath.Join(workspaceDir, inClusterDownloadDoneFile)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, replayInterruptSignals...)
	defer signal.Stop(sigCh)

	deadline := time.Now().Add(inClusterDownloadWaitLimit)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(doneMarker); err == nil {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-sigCh:
			return
		case <-ticker.C:
		}
	}
}

func runInClusterWorker(ctx context.Context, opts TestrunnerOptions, stdout, stderr io.Writer) int {
	cfgPath := strings.TrimSpace(opts.InClusterConfigPath)
	if cfgPath == "" {
		cfgPath = inClusterWorkerConfigPath
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: read in-cluster worker config %q: %v\n", cfgPath, err)
		return 1
	}
	var cfg InClusterWorkerConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		fmt.Fprintf(stderr, "ERROR: parse in-cluster worker config %q: %v\n", cfgPath, err)
		return 1
	}
	wOpts := cfg.Options
	wOpts.InClusterWorker = true
	wOpts.InClusterConfigPath = cfgPath
	if strings.TrimSpace(wOpts.HashSaltOverride) != "" {
		_ = os.Setenv(HashSaltEnv, wOpts.HashSaltOverride)
	}

	if err := ValidateTestrunnerFlags(wOpts, cfg.IsMultiKueue); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	var exitCode int
	if cfg.IsMultiKueue {
		code, usageErr, runErr := executeMultiKueueRun(ctx, wOpts, &cfg, stdout, stderr)
		if usageErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", usageErr)
			exitCode = 2
		} else if runErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
			exitCode = 1
		} else {
			exitCode = code
		}
	} else {
		plan, pErr := planSingleChamberRunWithInCluster(wOpts, &cfg)
		if pErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", pErr)
			exitCode = 2
		} else {
			code, runErr := executeSingleChamberRun(ctx, wOpts, plan, &cfg, stdout, stderr)
			if runErr != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
				exitCode = 1
			} else {
				exitCode = code
			}
		}
	}

	if cfg.WaitForDownload && ctx.Err() == nil {
		wsDir := filepath.Dir(cfgPath)
		if wsDir == "" || wsDir == "." {
			wsDir = inClusterWorkspaceDir
		}
		waitForInClusterArtifactDownload(ctx, wsDir, exitCode, stdout)
	}
	return exitCode
}
