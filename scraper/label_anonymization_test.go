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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestParseAndValidateAllowPlainLabels(t *testing.T) {
	validCases := []struct {
		pattern string
		match   []string
		noMatch []string
	}{
		{
			pattern: "pool",
			match:   []string{"pool", "POOL"},
			noMatch: []string{"corp.io/pool", "pool-2"},
		},
		{
			pattern: "topology.kubernetes.io/zone",
			match:   []string{"topology.kubernetes.io/zone"},
			noMatch: []string{"topology.kubernetes.io/region", "sub.topology.kubernetes.io/zone"},
		},
		{
			pattern: "corp.io/MyMixedKey",
			match:   []string{"corp.io/mymixedkey", "corp.io/MyMixedKey"},
			noMatch: []string{"corp.io/other", "sub.corp.io/MyMixedKey"},
		},
		{
			// Exact domain wildcard MUST NOT match subdomains (Issue #66 HNC requirement).
			pattern: "hnc.x-k8s.io/*",
			match:   []string{"hnc.x-k8s.io/included-namespace", "hnc.x-k8s.io/depth"},
			noMatch: []string{"team-a.tree.hnc.x-k8s.io/depth", "tree.hnc.x-k8s.io/depth", "included-namespace"},
		},
		{
			// Explicit subdomain wildcard MUST match subdomains ONLY, never the apex domain.
			pattern: "*.tree.hnc.x-k8s.io/*",
			match:   []string{"team-a.tree.hnc.x-k8s.io/depth", "a.b.tree.hnc.x-k8s.io/other"},
			noMatch: []string{"tree.hnc.x-k8s.io/depth", "hnc.x-k8s.io/depth", "not-tree.hnc.x-k8s.io/depth"},
		},
		{
			// Explicit subdomain + exact name matches only that name on subdomains.
			pattern: "*.tree.hnc.x-k8s.io/depth",
			match:   []string{"team-a.tree.hnc.x-k8s.io/depth", "a.b.tree.hnc.x-k8s.io/depth"},
			noMatch: []string{"team-a.tree.hnc.x-k8s.io/other", "tree.hnc.x-k8s.io/depth"},
		},
	}

	for _, tc := range validCases {
		pat, err := parseLabelAllowlistPattern(tc.pattern)
		if err != nil {
			t.Fatalf("parseLabelAllowlistPattern(%q) unexpected error: %v", tc.pattern, err)
		}
		if err := ValidateAllowPlainLabels([]string{tc.pattern}); err != nil {
			t.Fatalf("ValidateAllowPlainLabels(%q) unexpected error: %v", tc.pattern, err)
		}
		for _, k := range tc.match {
			if !pat.matches(strings.ToLower(k)) {
				t.Errorf("pattern %q expected to match %q, did not", tc.pattern, k)
			}
		}
		for _, k := range tc.noMatch {
			if pat.matches(strings.ToLower(k)) {
				t.Errorf("pattern %q expected NOT to match %q, matched", tc.pattern, k)
			}
		}
	}

	invalidPatterns := []string{
		"*",
		"*/*",
		"*/depth",
		"*.",
		"*.example.com",
		"*.example.com/foo*",
		"hnc.x-k8s.io/foo*",
		"a.*.example.com/*",
		"Corp.IO/key",
		"corp.io/a/b",
		"corp..io/*",
		"*.corp..io/*",
		"/name",
		"corp.io/",
		"bad key",
	}
	for _, raw := range invalidPatterns {
		if _, err := parseLabelAllowlistPattern(raw); err == nil {
			t.Errorf("parseLabelAllowlistPattern(%q) expected error, got nil", raw)
		}
		if err := ValidateAllowPlainLabels([]string{raw}); err == nil {
			t.Errorf("ValidateAllowPlainLabels(%q) expected error, got nil", raw)
		}
	}
}

func TestParseFlagsLabelAllowlistAndKeyHashing(t *testing.T) {
	var stderr bytes.Buffer

	cfg, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--allow-plain-labels", "hnc.x-k8s.io/*,topology.kubernetes.io/zone",
		"--allow-plain-labels", "*.public.example.com/*",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags allowlist valid failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg.HashNames || !cfg.HashAllLabels || cfg.HashLabelKeys {
		t.Fatalf("unexpected cfg flags: HashNames=%v HashAllLabels=%v HashLabelKeys=%v", cfg.HashNames, cfg.HashAllLabels, cfg.HashLabelKeys)
	}
	if len(cfg.AllowPlainLabels) != 3 {
		t.Fatalf("expected 3 allow-plain-labels entries, got %v", cfg.AllowPlainLabels)
	}

	// Empty --allow-plain-labels="" still activates allowlist mode.
	stderr.Reset()
	cfgEmpty, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--allow-plain-labels", "",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags empty allow-plain-labels failed: %v", err)
	}
	if !cfgEmpty.HashAllLabels || len(cfgEmpty.AllowPlainLabels) != 0 {
		t.Fatalf("expected HashAllLabels=true with empty allowlist, got %+v", cfgEmpty)
	}

	// --hash-label-keys implies --hash-all-labels.
	stderr.Reset()
	cfgKeys, _, _, err := parseFlags("cluster-scraper", []string{
		"--full-anonymization",
		"--hash-label-keys",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags --hash-label-keys failed: %v", err)
	}
	if !cfgKeys.FullAnonymization || !cfgKeys.HashAllLabels || !cfgKeys.HashLabelKeys {
		t.Fatalf("expected FullAnonymization+HashAllLabels+HashLabelKeys, got %+v", cfgKeys)
	}

	// Banner mentions allowlist mode and key hashing.
	var banner bytes.Buffer
	PrintStartupBanner(&banner, cfgKeys)
	bannerStr := banner.String()
	for _, want := range []string{
		"Label Anonymization Mode",
		"Hash Label Keys",
		"k-<32-hex>",
		"<built-in control labels only>",
	} {
		if !strings.Contains(bannerStr, want) {
			t.Errorf("PrintStartupBanner missing %q:\n%s", want, bannerStr)
		}
	}

	// Invalid flag combinations must fail.
	badInvocations := [][]string{
		{"--hash-all-labels"},
		{"--allow-plain-labels", "hnc.x-k8s.io/*"},
		{"--hash-label-keys"},
		{"--hash-names", "--extra-hash-labels", "foo", "--hash-all-labels"},
		{"--hash-names", "--extra-hash-labels", "foo", "--allow-plain-labels", "bar"},
		{"--full-anonymization", "--extra-hash-labels", "foo", "--hash-label-keys"},
		{"--hash-names", "--allow-plain-labels", "*"},
		{"--hash-names", "--allow-plain-labels", "hnc.x-k8s.io/foo*"},
	}
	for _, args := range badInvocations {
		stderr.Reset()
		if _, _, _, err := parseFlags("cluster-scraper", args, &stderr); err == nil {
			t.Errorf("parseFlags(%v) expected error, got nil", args)
		}
	}
}

func TestLabelAllowlistNoBlanketDomainExemption(t *testing.T) {
	salt := []byte("unit-test-allowlist-salt-1234567890")
	h := NewSensitiveDataHasherWithOptions(HasherOptions{
		LabelAllowlistMode: true,
		AllowPlainLabels:   []string{"hnc.x-k8s.io/*"},
		Salt:               salt,
	})

	// Labels across kubernetes.io, k8s.io, x-k8s.io, custom domains, and unprefixed keys MUST all be hashed.
	mustHash := []string{
		"topology.kubernetes.io/zone",
		"topology.kubernetes.io/region",
		"node.kubernetes.io/instance-type",
		"kubernetes.io/os",
		"kubernetes.io/arch",
		"kubernetes.io/hostname",
		"beta.kubernetes.io/os",
		"app.kubernetes.io/name",
		"custom.k8s.io/secret",
		"custom.x-k8s.io/secret",
		"team-a.tree.hnc.x-k8s.io/depth",
		"sub.kueue-optimizer.gke.io/secret",
		"pool",
		"type",
		"cloud.google.com/gke-nodepool",
	}
	for _, k := range mustHash {
		if !h.ShouldHashLabel(k) {
			t.Errorf("ShouldHashLabel(%q) = false, want true in allowlist mode", k)
		}
		if !h.ShouldHashWorkloadLabel(k) {
			t.Errorf("ShouldHashWorkloadLabel(%q) = false, want true in allowlist mode", k)
		}
	}

	// Minimal built-in control labels + user allowlist stay plain.
	mustStayPlain := []string{
		"hnc.x-k8s.io/included-namespace",
		KueuePriorityClassLabel,
		KueueManagedLabel,
		"kueue.x-k8s.io/exclude",
		KueueMultiKueueOriginLabel,
		KueueMultiKueueWorkerPodLabel,
		"kueue.x-k8s.io/pod-group-total-count",
		"kueue.x-k8s.io/pod-group-fast-admission",
		KueuePodGroupPodIndexLabel,
		"kueue.x-k8s.io/max-exec-time-seconds",
		"kwok.x-k8s.io/node",
		"node.kubernetes.io/not-ready",
		"node.kubernetes.io/unschedulable",
		"batch.kubernetes.io/job-completion-index",
		"kueue-optimizer.gke.io/long-running-pod",
	}
	for _, k := range mustStayPlain {
		if h.ShouldHashLabel(k) {
			t.Errorf("ShouldHashLabel(%q) = true, want false", k)
		}
	}

	// Without --full-anonymization, entity-ref labels (queue-name, kubernetes.io/metadata.name) must match
	// plain LocalQueue/Namespace names instead of being hashed to h-....
	podLabels := SanitizeLabels(map[string]string{
		KueueQueueLabel:                   "team-lq",
		"kubernetes.io/metadata.name":     "team-ns",
		"hnc.x-k8s.io/included-namespace": "true",
		"team-a.tree.hnc.x-k8s.io/depth":  "1",
		"topology.kubernetes.io/zone":     "us-central1-a",
	}, h)
	if podLabels[KueueQueueLabel] != "team-lq" {
		t.Errorf("queue-name = %q, want plain 'team-lq' without --full-anonymization", podLabels[KueueQueueLabel])
	}
	if podLabels["kubernetes.io/metadata.name"] != "team-ns" {
		t.Errorf("metadata.name = %q, want plain 'team-ns' without --full-anonymization", podLabels["kubernetes.io/metadata.name"])
	}
	if podLabels["hnc.x-k8s.io/included-namespace"] != "true" {
		t.Errorf("hnc.x-k8s.io/included-namespace = %q, want 'true'", podLabels["hnc.x-k8s.io/included-namespace"])
	}
	if !strings.HasPrefix(podLabels["team-a.tree.hnc.x-k8s.io/depth"], "h-") {
		t.Errorf("team-a.tree.hnc.x-k8s.io/depth = %q, want hashed h-...", podLabels["team-a.tree.hnc.x-k8s.io/depth"])
	}
	if !strings.HasPrefix(podLabels["topology.kubernetes.io/zone"], "h-") {
		t.Errorf("topology.kubernetes.io/zone = %q, want hashed h-...", podLabels["topology.kubernetes.io/zone"])
	}

	// Under --full-anonymization + allowlist: user-allowlisted cloud.google.com/gke-nodepool stays plain,
	// while kubernetes.io/hostname is always hashed to match anonymized Node.metadata.name.
	hFull := NewSensitiveDataHasherWithOptions(HasherOptions{
		FullAnonymization:  true,
		LabelAllowlistMode: true,
		AllowPlainLabels:   []string{"cloud.google.com/gke-nodepool", "kubernetes.io/hostname"},
		Salt:               salt,
	})
	if hFull.ShouldHashLabel("cloud.google.com/gke-nodepool") {
		t.Errorf("explicitly allowlisted cloud.google.com/gke-nodepool should stay plain under allowlist mode")
	}
	if !hFull.ShouldHashLabel("kubernetes.io/hostname") {
		t.Errorf("kubernetes.io/hostname must stay hashed under --full-anonymization to match anonymized Node names")
	}
}

func TestHashLabelKeysConsistencyAcrossAllObjects(t *testing.T) {
	salt := []byte("unit-test-hash-label-keys-salt-123456")
	h := NewSensitiveDataHasherWithOptions(HasherOptions{
		FullAnonymization:  true,
		LabelAllowlistMode: true,
		HashLabelKeys:      true,
		AllowPlainLabels:   []string{"hnc.x-k8s.io/*", "*.public.example.com/*"},
		Salt:               salt,
		RecordDictionary:   true,
	})
	lkh, ok := h.(LabelKeyHasher)
	if !ok {
		t.Fatalf("expected hasher to implement LabelKeyHasher")
	}

	// Verify key hash format & domain separation from HashName.
	fabricKey := "corp.internal/fabric-block"
	rackKey := "corp.internal/rack-slice"
	hncSubKey := "secret-team.tree.hnc.x-k8s.io/depth"
	taintKey := "corp.internal/accelerator-pool"
	spreadKey := "corp.internal/spread-ring"
	podIdxKey := "corp.internal/custom-pod-idx"
	exclTopoKey := "corp.internal/jobset-excl"
	lwsSubKey := "corp.internal/lws-subgroup"
	apexKey := "public.example.com/secret-apex"
	subAllowKey := "tier1.public.example.com/class"
	hncExactKey := "hnc.x-k8s.io/included-namespace"

	kFabric := lkh.HashLabelKey(fabricKey)
	kRack := lkh.HashLabelKey(rackKey)
	kHncSub := lkh.HashLabelKey(hncSubKey)
	kTaint := lkh.HashLabelKey(taintKey)
	kSpread := lkh.HashLabelKey(spreadKey)
	kPodIdx := lkh.HashLabelKey(podIdxKey)
	kExclTopo := lkh.HashLabelKey(exclTopoKey)
	kLwsSub := lkh.HashLabelKey(lwsSubKey)
	kApex := lkh.HashLabelKey(apexKey)

	for _, pair := range [][2]string{
		{fabricKey, kFabric},
		{rackKey, kRack},
		{hncSubKey, kHncSub},
		{taintKey, kTaint},
		{spreadKey, kSpread},
		{podIdxKey, kPodIdx},
		{exclTopoKey, kExclTopo},
		{lwsSubKey, kLwsSub},
		{apexKey, kApex},
	} {
		orig, hashed := pair[0], pair[1]
		if !strings.HasPrefix(hashed, "k-") || len(hashed) != 34 {
			t.Fatalf("HashLabelKey(%q) = %q, want k-<32-hex> (len 34)", orig, hashed)
		}
		if errs := validation.IsQualifiedName(hashed); len(errs) > 0 {
			t.Fatalf("HashLabelKey(%q) = %q is not a valid K8s qualified name: %v", orig, hashed, errs)
		}
		if hashed == h.HashName(orig) {
			t.Fatalf("HashLabelKey(%q) collided with HashName(%q)", orig, orig)
		}
	}
	// Allowlisted & system keys stay plain.
	for _, plainKey := range []string{
		hncExactKey,
		subAllowKey,
		"kubernetes.io/hostname",
		"kubernetes.io/metadata.name",
		KueueQueueLabel,
		KueuePriorityClassLabel,
		"kwok.x-k8s.io/node",
		"node.kubernetes.io/not-ready",
	} {
		if got := lkh.HashLabelKey(plainKey); got != plainKey {
			t.Errorf("HashLabelKey(%q) = %q, want plain %q", plainKey, got, plainKey)
		}
	}

	// 1. Node
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-node-01",
			Labels: map[string]string{
				"kubernetes.io/hostname":      "gpu-node-01",
				fabricKey:                     "block-alpha",
				rackKey:                       "rack-01",
				apexKey:                       "internal-v1",
				subAllowKey:                   "gpu-high",
				"topology.kubernetes.io/zone": "secret-zone-1",
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: "kwok.x-k8s.io/node", Value: "fake", Effect: corev1.TaintEffectNoSchedule},
				{Key: "node.kubernetes.io/not-ready", Effect: corev1.TaintEffectNoSchedule},
				{Key: taintKey, Value: "reserved-team-x", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	sanNode := SanitizeNode(node, h)
	nodeLabels := sanNode["metadata"].(map[string]any)["labels"].(map[string]any)
	if nodeLabels["kubernetes.io/hostname"] != h.HashName("gpu-node-01") {
		t.Errorf("Node hostname = %v, want %q", nodeLabels["kubernetes.io/hostname"], h.HashName("gpu-node-01"))
	}
	if nodeLabels[kFabric] != h.HashName("block-alpha") {
		t.Errorf("Node fabric label = %v, want %q", nodeLabels[kFabric], h.HashName("block-alpha"))
	}
	if nodeLabels[kRack] != h.HashName("rack-01") {
		t.Errorf("Node rack label = %v, want %q", nodeLabels[kRack], h.HashName("rack-01"))
	}
	if nodeLabels[kApex] != h.HashName("internal-v1") {
		t.Errorf("Node apex label = %v, want %q", nodeLabels[kApex], h.HashName("internal-v1"))
	}
	if nodeLabels[subAllowKey] != "gpu-high" {
		t.Errorf("Node allowlisted subdomain label = %v, want 'gpu-high'", nodeLabels[subAllowKey])
	}
	if _, leaked := nodeLabels[fabricKey]; leaked {
		t.Errorf("Node leaked raw key %q", fabricKey)
	}
	nodeTaints := sanNode["spec"].(map[string]any)["taints"].([]any)
	taint2 := nodeTaints[2].(map[string]any)
	if taint2["key"] != kTaint || taint2["value"] != h.HashName("reserved-team-x") {
		t.Errorf("Node custom taint = %+v, want key=%s val=%s", taint2, kTaint, h.HashName("reserved-team-x"))
	}
	if nodeTaints[0].(map[string]any)["key"] != "kwok.x-k8s.io/node" || nodeTaints[0].(map[string]any)["value"] != "fake" {
		t.Errorf("KWOK taint modified: %+v", nodeTaints[0])
	}

	// 2. Namespace + ClusterQueue.spec.namespaceSelector (including HNC exact vs subdomain + Exists)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "secret-team",
			Labels: map[string]string{
				"kubernetes.io/metadata.name": "secret-team",
				hncExactKey:                   "true",
				hncSubKey:                     "1",
			},
		},
	}
	sanNS := SanitizeNamespace(ns, h)
	nsLabels := sanNS["metadata"].(map[string]any)["labels"].(map[string]any)
	if nsLabels["kubernetes.io/metadata.name"] != h.HashName("secret-team") {
		t.Errorf("Namespace metadata.name label mismatch: %v", nsLabels["kubernetes.io/metadata.name"])
	}
	if nsLabels[hncExactKey] != "true" {
		t.Errorf("Namespace HNC exact label mismatch: %v", nsLabels[hncExactKey])
	}
	if nsLabels[kHncSub] != h.HashName("1") {
		t.Errorf("Namespace HNC subdomain label mismatch: %v", nsLabels[kHncSub])
	}

	cq := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-secret"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					hncExactKey: "true",
					hncSubKey:   "1",
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: hncSubKey, Operator: metav1.LabelSelectorOpExists},
				},
			},
		},
	}
	sanCQ := SanitizeClusterQueue(cq, h)
	nsSel := sanCQ["spec"].(map[string]any)["namespaceSelector"].(map[string]any)
	cqML := nsSel["matchLabels"].(map[string]any)
	if cqML[hncExactKey] != "true" || cqML[kHncSub] != h.HashName("1") {
		t.Errorf("ClusterQueue namespaceSelector.matchLabels mismatch: %+v", cqML)
	}
	cqME := nsSel["matchExpressions"].([]any)[0].(map[string]any)
	if cqME["key"] != kHncSub {
		t.Errorf("ClusterQueue namespaceSelector.matchExpressions[0].key = %v, want %q", cqME["key"], kHncSub)
	}

	// 3. ResourceFlavor + RuntimeClass + Topology + TopologyAssignment
	rf := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "rf-gpu"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{fabricKey: "block-alpha", subAllowKey: "gpu-high"},
			NodeTaints: []corev1.Taint{{Key: taintKey, Value: "reserved-team-x", Effect: corev1.TaintEffectNoSchedule}},
			Tolerations: []corev1.Toleration{
				{Key: taintKey, Operator: corev1.TolerationOpEqual, Value: "reserved-team-x", Effect: corev1.TaintEffectNoSchedule},
				{Operator: corev1.TolerationOpExists}, // wildcard toleration must keep empty key
			},
		},
	}
	sanRF := SanitizeResourceFlavor(rf, h)
	rfSpec := sanRF["spec"].(map[string]any)
	if rfSpec["nodeLabels"].(map[string]any)[kFabric] != h.HashName("block-alpha") {
		t.Errorf("ResourceFlavor nodeLabels mismatch: %+v", rfSpec["nodeLabels"])
	}
	if rfSpec["nodeTaints"].([]any)[0].(map[string]any)["key"] != kTaint {
		t.Errorf("ResourceFlavor nodeTaints mismatch: %+v", rfSpec["nodeTaints"])
	}
	rfTols := rfSpec["tolerations"].([]any)
	if rfTols[0].(map[string]any)["key"] != kTaint || rfTols[0].(map[string]any)["value"] != h.HashName("reserved-team-x") {
		t.Errorf("ResourceFlavor toleration[0] mismatch: %+v", rfTols[0])
	}
	if _, hasKey := rfTols[1].(map[string]any)["key"]; hasKey {
		t.Errorf("Wildcard toleration should not get a key: %+v", rfTols[1])
	}

	rc := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-gpu"},
		Handler:    "runc",
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{fabricKey: "block-alpha"},
			Tolerations:  []corev1.Toleration{{Key: taintKey, Operator: corev1.TolerationOpExists}},
		},
	}
	sanRC := SanitizeRuntimeClass(rc, h)
	rcSched := sanRC["scheduling"].(map[string]any)
	if rcSched["nodeSelector"].(map[string]any)[kFabric] != h.HashName("block-alpha") {
		t.Errorf("RuntimeClass nodeSelector mismatch: %+v", rcSched["nodeSelector"])
	}
	if rcSched["tolerations"].([]any)[0].(map[string]any)["key"] != kTaint {
		t.Errorf("RuntimeClass toleration mismatch: %+v", rcSched["tolerations"])
	}

	topo := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: "corp-topo"},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{
				{NodeLabel: fabricKey},
				{NodeLabel: rackKey},
				{NodeLabel: "kubernetes.io/hostname"},
			},
		},
	}
	sanTopo := SanitizeTopology(topo, h)
	levels := sanTopo["spec"].(map[string]any)["levels"].([]any)
	if levels[0].(map[string]any)["nodeLabel"] != kFabric ||
		levels[1].(map[string]any)["nodeLabel"] != kRack ||
		levels[2].(map[string]any)["nodeLabel"] != "kubernetes.io/hostname" {
		t.Errorf("Topology levels mismatch: %+v", levels)
	}

	univBlock := "block-alpha"
	pfx := "rack-"
	psa := SanitizePodSetAssignments([]kueuev1beta2.PodSetAssignment{
		{
			Name: "main",
			TopologyAssignment: &kueuev1beta2.TopologyAssignment{
				Levels: []string{fabricKey, rackKey, "kubernetes.io/hostname"},
				Slices: []kueuev1beta2.TopologyAssignmentSlice{
					{
						DomainCount: 1,
						ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
							{Universal: &univBlock},
							{Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{Prefix: &pfx, Roots: []string{"01"}}},
							{Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{Roots: []string{"gpu-node-01"}}},
						},
					},
				},
			},
		},
	}, h)
	ta := psa[0].TopologyAssignment
	if ta.Levels[0] != kFabric || ta.Levels[1] != kRack || ta.Levels[2] != "kubernetes.io/hostname" {
		t.Errorf("TopologyAssignment.Levels = %v, want [%s %s kubernetes.io/hostname]", ta.Levels, kFabric, kRack)
	}
	if *ta.Slices[0].ValuesPerLevel[0].Universal != h.HashName("block-alpha") {
		t.Errorf("TopologyAssignment level 0 value mismatch: %q", *ta.Slices[0].ValuesPerLevel[0].Universal)
	}
	if ta.Slices[0].ValuesPerLevel[1].Individual.Roots[0] != h.HashName("rack-01") {
		t.Errorf("TopologyAssignment level 1 value mismatch: %q", ta.Slices[0].ValuesPerLevel[1].Individual.Roots[0])
	}
	if ta.Slices[0].ValuesPerLevel[2].Individual.Roots[0] != h.HashName("gpu-node-01") {
		t.Errorf("TopologyAssignment hostname value mismatch: %q", ta.Slices[0].ValuesPerLevel[2].Individual.Roots[0])
	}

	// 4. Job with PodAffinity, TopologySpreadConstraints, NodeSelector, NodeAffinity, Taints/Tolerations, and TAS annotations
	sliceConstraintsJSON := `[{"topology":"corp.internal/fabric-block","size":8},{"topology":"kubernetes.io/hostname","size":2}]`
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job",
			Namespace: "secret-team",
			Labels: map[string]string{
				KueueQueueLabel:         "lq-secret",
				KueuePriorityClassLabel: "high-prio",
				spreadKey:               "ring-a",
			},
			Annotations: map[string]string{
				KueuePodSetRequiredTopologyAnnot:      rackKey,
				KueuePodSetPreferredTopologyAnnot:     fabricKey,
				KueuePodSetSliceRequiredTopologyAnnot: fabricKey,
				KueuePodSetSliceConstraintsAnnot:      sliceConstraintsJSON,
				KueuePodGroupPodIndexLabelAnnot:       podIdxKey,
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						spreadKey: "ring-a",
						podIdxKey: "0",
					},
					Annotations: map[string]string{
						KueuePodSetRequiredTopologyAnnot: rackKey,
					},
				},
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{fabricKey: "block-alpha"},
					Tolerations:  []corev1.Toleration{{Key: taintKey, Operator: corev1.TolerationOpEqual, Value: "reserved-team-x"}},
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{
									{
										MatchExpressions: []corev1.NodeSelectorRequirement{
											{Key: rackKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"rack-01"}},
											{Key: apexKey, Operator: corev1.NodeSelectorOpExists},
										},
									},
								},
							},
						},
						PodAffinity: &corev1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
								{
									LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{spreadKey: "ring-a"}},
									NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{hncSubKey: "1"}},
									TopologyKey:       rackKey,
									MatchLabelKeys:    []string{spreadKey, "kubernetes.io/hostname"},
									MismatchLabelKeys: []string{podIdxKey},
								},
							},
						},
					},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       fabricKey,
							WhenUnsatisfiable: corev1.DoNotSchedule,
							LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{spreadKey: "ring-a"}},
							MatchLabelKeys:    []string{spreadKey},
						},
					},
					Containers: []corev1.Container{{Name: "trainer", Image: "secret/img:v1"}},
				},
			},
		},
	}
	sanJob := SanitizeJob(job, DefaultPauseImage, h)
	if err := SanitizeError(h); err != nil {
		t.Fatalf("unexpected SanitizeError on valid Job: %v", err)
	}
	jobAnnots := sanJob["metadata"].(map[string]any)["annotations"].(map[string]any)
	if jobAnnots[KueuePodSetRequiredTopologyAnnot] != kRack {
		t.Errorf("podset-required-topology = %v, want %q", jobAnnots[KueuePodSetRequiredTopologyAnnot], kRack)
	}
	if jobAnnots[KueuePodSetPreferredTopologyAnnot] != kFabric {
		t.Errorf("podset-preferred-topology = %v, want %q", jobAnnots[KueuePodSetPreferredTopologyAnnot], kFabric)
	}
	if jobAnnots[KueuePodSetSliceRequiredTopologyAnnot] != kFabric {
		t.Errorf("podset-slice-required-topology = %v, want %q", jobAnnots[KueuePodSetSliceRequiredTopologyAnnot], kFabric)
	}
	if jobAnnots[KueuePodGroupPodIndexLabelAnnot] != kPodIdx {
		t.Errorf("pod-group-pod-index-label = %v, want %q", jobAnnots[KueuePodGroupPodIndexLabelAnnot], kPodIdx)
	}
	var parsedConstraints []map[string]any
	if err := json.Unmarshal([]byte(jobAnnots[KueuePodSetSliceConstraintsAnnot].(string)), &parsedConstraints); err != nil {
		t.Fatalf("unmarshal sanitized slice constraints: %v", err)
	}
	if len(parsedConstraints) != 2 ||
		parsedConstraints[0]["topology"] != kFabric ||
		parsedConstraints[0]["size"] != float64(8) ||
		parsedConstraints[1]["topology"] != "kubernetes.io/hostname" ||
		parsedConstraints[1]["size"] != float64(2) {
		t.Errorf("unexpected sanitized slice constraints: %+v", parsedConstraints)
	}

	podSpec := sanJob["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	podAffTerm := podSpec["affinity"].(map[string]any)["podAffinity"].(map[string]any)["requiredDuringSchedulingIgnoredDuringExecution"].([]any)[0].(map[string]any)
	if podAffTerm["topologyKey"] != kRack {
		t.Errorf("PodAffinityTerm.topologyKey = %v, want %q", podAffTerm["topologyKey"], kRack)
	}
	mlk := podAffTerm["matchLabelKeys"].([]any)
	if mlk[0] != kSpread || mlk[1] != "kubernetes.io/hostname" {
		t.Errorf("PodAffinityTerm.matchLabelKeys = %v, want [%s kubernetes.io/hostname]", mlk, kSpread)
	}
	mmlk := podAffTerm["mismatchLabelKeys"].([]any)
	if mmlk[0] != kPodIdx {
		t.Errorf("PodAffinityTerm.mismatchLabelKeys = %v, want [%s]", mmlk, kPodIdx)
	}
	tsc := podSpec["topologySpreadConstraints"].([]any)[0].(map[string]any)
	if tsc["topologyKey"] != kFabric || tsc["matchLabelKeys"].([]any)[0] != kSpread {
		t.Errorf("TopologySpreadConstraint mismatch: %+v", tsc)
	}

	// 5. JobSet & LeaderWorkerSet exclusive-topology annotations
	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "js-excl",
			Namespace: "secret-team",
			Annotations: map[string]string{
				JobSetExclusiveTopologyAnnot:          exclTopoKey,
				JobSetGraduatedExclusiveTopologyAnnot: exclTopoKey,
			},
		},
	}
	sanJS := SanitizeJobSet(js, DefaultPauseImage, h)
	jsAnn := sanJS["metadata"].(map[string]any)["annotations"].(map[string]any)
	if jsAnn[JobSetExclusiveTopologyAnnot] != kExclTopo || jsAnn[JobSetGraduatedExclusiveTopologyAnnot] != kExclTopo {
		t.Errorf("JobSet exclusive-topology annotations mismatch: %+v", jsAnn)
	}

	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-excl",
			Namespace: "secret-team",
			Annotations: map[string]string{
				LWSExclusiveTopologyAnnot:         exclTopoKey,
				LWSSubGroupExclusiveTopologyAnnot: lwsSubKey,
			},
		},
	}
	sanLWS := SanitizeLeaderWorkerSet(lws, DefaultPauseImage, h)
	lwsAnn := sanLWS["metadata"].(map[string]any)["annotations"].(map[string]any)
	if lwsAnn[LWSExclusiveTopologyAnnot] != kExclTopo || lwsAnn[LWSSubGroupExclusiveTopologyAnnot] != kLwsSub {
		t.Errorf("LeaderWorkerSet exclusive-topology annotations mismatch: %+v", lwsAnn)
	}

	// 6. Verify dictionary contains every hashed key mapping and zero raw sensitive tokens leak into JSON.
	dictMap := make(map[string]string)
	for _, entry := range DictionaryEntries(h) {
		dictMap[entry.Anonymized] = entry.Original
	}
	for _, pair := range [][2]string{
		{kFabric, fabricKey},
		{kRack, rackKey},
		{kHncSub, hncSubKey},
		{kTaint, taintKey},
		{kSpread, spreadKey},
		{kPodIdx, podIdxKey},
		{kExclTopo, exclTopoKey},
		{kLwsSub, lwsSubKey},
		{kApex, apexKey},
	} {
		if dictMap[pair[0]] != pair[1] {
			t.Errorf("dictionary[%q] = %q, want %q", pair[0], dictMap[pair[0]], pair[1])
		}
	}

	allJSON, err := json.Marshal([]any{sanNode, sanNS, sanCQ, sanRF, sanRC, sanTopo, psa, sanJob, sanJS, sanLWS})
	if err != nil {
		t.Fatalf("marshal all sanitized objects: %v", err)
	}
	blob := string(allJSON)
	for _, secret := range []string{
		"corp.internal",
		"secret-team",
		"secret-zone-1",
		"block-alpha",
		"rack-01",
		"reserved-team-x",
		"ring-a",
		"secret-apex",
		"internal-v1",
		"gpu-node-01",
	} {
		if strings.Contains(blob, secret) {
			t.Errorf("sanitized JSON leaked raw secret %q", secret)
		}
	}
}

func TestNodeAffinityGtLtValidationAndScraperRunFailure(t *testing.T) {
	salt := []byte("unit-test-gt-lt-validation-salt-12345")

	// 1. Unit check: Required and Preferred Gt/Lt fail when key is not allowlisted.
	for _, tc := range []struct {
		name string
		aff  *corev1.Affinity
	}{
		{
			name: "required-Gt",
			aff: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: "hw.example.com/gpu-gen", Operator: corev1.NodeSelectorOpGt, Values: []string{"7"},
							}},
						}},
					},
				},
			},
		},
		{
			name: "preferred-Lt",
			aff: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
						Weight: 50,
						Preference: corev1.NodeSelectorTerm{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: "hw.example.com/rack-power-kw", Operator: corev1.NodeSelectorOpLt, Values: []string{"120"},
							}},
						},
					}},
				},
			},
		},
	} {
		hFail := NewSensitiveDataHasherWithOptions(HasherOptions{
			FullAnonymization:  true,
			LabelAllowlistMode: true,
			HashLabelKeys:      true,
			Salt:               salt,
		})
		if err := ValidateNodeAffinity(tc.aff, hFail); err == nil {
			t.Fatalf("%s: expected ValidateNodeAffinity error, got nil", tc.name)
		}
		_ = SanitizeAffinity(tc.aff, hFail)
		if err := SanitizeError(hFail); err == nil {
			t.Fatalf("%s: expected SanitizeError after SanitizeAffinity, got nil", tc.name)
		}

		// With the key allowlisted, numeric Gt/Lt values MUST stay plain integers even if a protected Cohort has the same string!
		hOK := NewSensitiveDataHasherWithOptions(HasherOptions{
			FullAnonymization:  true,
			LabelAllowlistMode: true,
			HashLabelKeys:      true,
			AllowPlainLabels:   []string{"hw.example.com/*"},
			Salt:               salt,
		})
		registerProtectedName(hOK, "Cohort", "7")
		registerProtectedName(hOK, "Cohort", "120")
		if err := ValidateNodeAffinity(tc.aff, hOK); err != nil {
			t.Fatalf("%s: unexpected ValidateNodeAffinity error with allowlist: %v", tc.name, err)
		}
		out := SanitizeAffinity(tc.aff, hOK)
		if err := SanitizeError(hOK); err != nil {
			t.Fatalf("%s: unexpected SanitizeError with allowlist: %v", tc.name, err)
		}
		rawOut, _ := json.Marshal(out)
		if !strings.Contains(string(rawOut), `"7"`) && !strings.Contains(string(rawOut), `"120"`) {
			t.Errorf("%s: expected plain numeric Gt/Lt value to be preserved, got %s", tc.name, string(rawOut))
		}
	}

	makeGtJob := func(name, key string, op corev1.NodeSelectorOperator, val string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels:    map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Affinity: &corev1.Affinity{
							NodeAffinity: &corev1.NodeAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
									NodeSelectorTerms: []corev1.NodeSelectorTerm{{
										MatchExpressions: []corev1.NodeSelectorRequirement{{
											Key: key, Operator: op, Values: []string{val},
										}},
									}},
								},
							},
						},
						Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
					},
				},
			},
		}
	}

	// 2. End-to-end Scraper.Run at t0: MUST fail before writing ReadyFile or emitting offending job.
	t.Run("scraper-fails-at-t0-on-non-allowlisted-Gt", func(t *testing.T) {
		tmp := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready.json")
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset(makeGtJob("gt-job-t0", "hw.example.com/gpu-gen", corev1.NodeSelectorOpGt, "7"))
		s := NewScraper(Config{
			Interval:           5 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			HashSalt:           salt,
			DisableKueueConfig: true,
			ReadyFile:          readyFile,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := s.Run(ctx)
		if err == nil || !strings.Contains(err.Error(), "hw.example.com/gpu-gen") || !strings.Contains(err.Error(), "Gt") {
			t.Fatalf("expected Gt allowlist error from Scraper.Run, got: %v", err)
		}
		if _, statErr := os.Stat(readyFile); !os.IsNotExist(statErr) {
			t.Errorf("ReadyFile should not exist when t0 fails Gt/Lt validation")
		}
		if wfLog.Count() != 0 {
			t.Errorf("expected 0 workflow events written on failed Gt job, got %d", wfLog.Count())
		}
	})

	// 3. End-to-end Scraper.Run during watch (post-t0): MUST cancel runCtx and return Lt error immediately.
	t.Run("scraper-fails-during-watch-on-non-allowlisted-Lt", func(t *testing.T) {
		tmp := t.TempDir()
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset()
		jobWatcher := watch.NewFake()
		kube.PrependWatchReactor("jobs", k8stesting.DefaultWatchReactor(jobWatcher, nil))

		s := NewScraper(Config{
			Interval:           30 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			HashSalt:           salt,
			DisableKueueConfig: true,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- s.Run(ctx)
		}()

		// Send post-t0 Job with Lt on non-allowlisted key.
		time.Sleep(150 * time.Millisecond)
		jobWatcher.Add(makeGtJob("lt-job-watch", "hw.example.com/rack-power-kw", corev1.NodeSelectorOpLt, "120"))

		select {
		case err := <-errCh:
			if err == nil || !strings.Contains(err.Error(), "hw.example.com/rack-power-kw") || !strings.Contains(err.Error(), "Lt") {
				t.Fatalf("expected Lt allowlist error from watch, got: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Scraper.Run to fail on post-t0 Lt Job")
		}
	})

	// 4. Positive end-to-end Scraper.Run with allowlisted Gt key succeeds cleanly.
	t.Run("scraper-succeeds-when-Gt-key-allowlisted", func(t *testing.T) {
		tmp := t.TempDir()
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset(makeGtJob("gt-job-ok", "hw.example.com/gpu-gen", corev1.NodeSelectorOpGt, "7"))
		s := NewScraper(Config{
			Interval:           5 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			AllowPlainLabels:   []string{"hw.example.com/gpu-gen"},
			HashSalt:           salt,
			DisableKueueConfig: true,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := s.Run(ctx); err != nil {
			t.Fatalf("Scraper.Run with allowlisted Gt key failed: %v", err)
		}
		if wfLog.Count() != 1 {
			t.Fatalf("expected 1 workflow event written, got %d", wfLog.Count())
		}
	})
}
