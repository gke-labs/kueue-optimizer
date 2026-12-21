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

package chamber

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestOCIRegistryHTTPClient(t *testing.T) {
	var mu sync.Mutex
	deletedDigests := []string{}
	sawAccept := ""

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v2/_catalog":
			_ = json.NewEncoder(w).Encode(map[string]any{"repositories": []string{"kueue", "ext-ctrl"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/kueue/tags/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "kueue", "tags": []string{"v2", "v1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/ext-ctrl/tags/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "ext-ctrl", "tags": []string{"dev"}})
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/"):
			mu.Lock()
			sawAccept = r.Header.Get("Accept")
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", "sha256:deadbeef")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v2/kueue/manifests/"):
			mu.Lock()
			deletedDigests = append(deletedDigests, strings.TrimPrefix(r.URL.Path, "/v2/kueue/manifests/"))
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	client := &http.Client{Transport: newNoProxyHTTPTransport()}
	defer client.CloseIdleConnections()

	if !probeHTTPReadyWithClient(ctx, client, srv.URL, "/v2/", 2*time.Second) {
		t.Fatalf("probeHTTPReadyWithClient returned false")
	}

	digest, err := fetchRegistryManifestDigestWithClient(ctx, client, srv.URL, "kueue", "v1")
	if err != nil || digest != "sha256:deadbeef" {
		t.Fatalf("fetchRegistryManifestDigestWithClient = (%q, %v), want (sha256:deadbeef, nil)", digest, err)
	}
	if !strings.Contains(sawAccept, "application/vnd.oci.image.index.v1+json") {
		t.Errorf("missing OCI index Accept header: %q", sawAccept)
	}

	entries, err := listRegistryImagesWithClient(ctx, client, srv.URL, "localhost:30500")
	if err != nil {
		t.Fatalf("listRegistryImagesWithClient: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("listRegistryImagesWithClient len = %d, want 3", len(entries))
	}
	if entries[0].Repository != "ext-ctrl" || entries[0].Tag != "dev" || entries[0].ImageRef != "localhost:30500/ext-ctrl:dev" {
		t.Errorf("unexpected first entry (expected sorted repositories): %+v", entries[0])
	}
	if entries[1].Repository != "kueue" || entries[1].Tag != "v1" || entries[1].ImageRef != "localhost:30500/kueue:v1" {
		t.Errorf("unexpected second entry: %+v", entries[1])
	}

	if err := deleteRegistryManifestWithClient(ctx, client, srv.URL, "kueue", "sha256:deadbeef"); err != nil {
		t.Fatalf("deleteRegistryManifestWithClient: %v", err)
	}
	if !slices.Equal(deletedDigests, []string{"sha256:deadbeef"}) {
		t.Errorf("deletedDigests = %v", deletedDigests)
	}
}

func TestResolveClusterRegistryPortCollisionAvoidance(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "other-svc", Namespace: "other-ns"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30500}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "existing-chamber"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30611}}},
		},
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	// 1. Default port 30500 occupied -> linear probes to 30501.
	mgr1, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "new-chamber",
		HostClient:       host,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr1.Close()
	port1, err := mgr1.ResolveClusterRegistryPort(ctx, true)
	if err != nil || port1 != 30501 {
		t.Fatalf("ResolveClusterRegistryPort(collision) = (%d, %v), want (30501, nil)", port1, err)
	}

	// 2. Explicit --registry-port colliding fails fast.
	explicitPort := 30500
	mgr2, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "explicit-chamber",
		RegistryPort:     &explicitPort,
		HostClient:       host,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()
	if _, err := mgr2.ResolveClusterRegistryPort(ctx, true); err == nil {
		t.Fatalf("expected error for explicit colliding registry port")
	}

	// 3. Reuses existing own kwok-registry NodePort 30611.
	mgr3, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "existing-chamber",
		HostClient:       host,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr3.Close()
	port3, err := mgr3.ResolveClusterRegistryPort(ctx, true)
	if err != nil || port3 != 30611 {
		t.Fatalf("ResolveClusterRegistryPort(reuse) = (%d, %v), want (30611, nil)", port3, err)
	}
}

func TestDockerHelpersAndEphemeralTagCleanup(t *testing.T) {
	// 1. Distinguish image-not-found from daemon-unavailable.
	downRunner := func(_ context.Context, _ time.Duration, _ bool, args ...string) (DockerExecResult, error) {
		if len(args) >= 3 && args[0] == "image" && args[1] == "inspect" {
			if args[2] == "missing:v1" {
				return DockerExecResult{Stderr: "Error: No such image: missing:v1", ExitCode: 1}, errors.New("exit 1")
			}
			return DockerExecResult{Stderr: "Cannot connect to the Docker daemon", ExitCode: 1}, errors.New("exit 1")
		}
		return DockerExecResult{}, nil
	}
	exists, err := dockerImageExistsLocallyWithRunner(context.Background(), downRunner, "missing:v1")
	if err != nil || exists {
		t.Fatalf("missing image: got (%v, %v), want (false, nil)", exists, err)
	}
	if _, err := dockerImageExistsLocallyWithRunner(context.Background(), downRunner, "any:v1"); !errors.Is(err, ErrDockerUnavailable) {
		t.Fatalf("daemon down: got err=%v, want ErrDockerUnavailable", err)
	}

	// 2. PrepareAdhocKueueImageBeforeDeploy fails fast on unqualified local ref when Docker is down,
	//    but allows remote registry ref.
	mgrLocal, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "c1", KueueImage: "my-local-kueue:dev", DockerRunner: downRunner})
	defer mgrLocal.Close()
	if err := mgrLocal.PrepareAdhocKueueImageBeforeDeploy(context.Background()); err == nil {
		t.Errorf("expected error for unqualified local image when Docker is down")
	}
	mgrRemote, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "c2", KueueImage: "docker.io/myorg/kueue:v1", DockerRunner: downRunner})
	defer mgrRemote.Close()
	if err := mgrRemote.PrepareAdhocKueueImageBeforeDeploy(context.Background()); err != nil {
		t.Errorf("expected remote image allowed when Docker is down, got %v", err)
	}

	// 3. PushImageToChamberRegistry always runs `docker rmi` on ephemeral tag even on push failure.
	var cmds [][]string
	pushRunner := func(_ context.Context, _ time.Duration, _ bool, args ...string) (DockerExecResult, error) {
		cmds = append(cmds, slices.Clone(args))
		if len(args) > 0 && args[0] == "push" {
			return DockerExecResult{Stderr: "push error", ExitCode: 1}, errors.New("exit 1")
		}
		return DockerExecResult{}, nil
	}
	mgrPush, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "c3", DockerRunner: pushRunner})
	defer mgrPush.Close()
	mgrPush.registryBaseURLOverride = "http://127.0.0.1:1"
	_, _, pushErr := mgrPush.PushImageToChamberRegistry(context.Background(), "my-local:v1", "kueue", "v1", false)
	if pushErr == nil {
		t.Fatalf("expected push error")
	}
	foundRmi := false
	for _, c := range cmds {
		if len(c) == 2 && c[0] == "rmi" && strings.HasPrefix(c[1], "localhost:") {
			foundRmi = true
		}
	}
	if !foundRmi {
		t.Errorf("expected ephemeral docker rmi on push failure, cmds=%v", cmds)
	}

	// 4. parseDFOutput.
	dfOut := "Filesystem           1K-blocks      Used Available Use% Mounted on\ntmpfs                  4194304    524288   3670016  13% /var/lib/registry\n"
	usage, err := parseDFOutput(dfOut)
	if err != nil {
		t.Fatalf("parseDFOutput: %v", err)
	}
	if usage.TotalMiB != 4096 || usage.UsedMiB != 512 || usage.UsePercent != "13%" {
		t.Errorf("unexpected df usage: %+v", usage)
	}
}
