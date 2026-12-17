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

package selftests

import (
	"fmt"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func buildST101NodeAffinityGtLt() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	appendInfraAt(&infra, labelAnonBaseTime, common.MakeKueueConfiguration(common.KueueConfigOptions{}))
	for i := 0; i < 8; i++ {
		rackZone, gpuGen, powerKW := "secret-rack-b", "6", "150"
		if i < 4 {
			rackZone, gpuGen, powerKW = "secret-rack-a", "8", "90"
		}
		appendInfraAt(&infra, labelAnonBaseTime, makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("corp.internal/fleet-id", "fleet-gtlt"),
			common.K("corp.internal/rack-zone", rackZone),
			common.K("hw.example.com/gpu-gen", gpuGen),
			common.K("hw.example.com/rack-power-kw", powerKW),
		), nil))
	}

	appendInfraAt(&infra, labelAnonBaseTime,
		makeAnonNS("ns-hw-gtlt", common.Obj(common.K("corp.internal/org", "hw-validation"))),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:       "rf-hw-pool",
			NodeLabels: common.Obj(common.K("corp.internal/fleet-id", "fleet-gtlt")),
		}),
		common.MakeWorkloadPriorityClass("prio-hw-std", "", 500),
		common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:           "cq-hw-gtlt",
			ResourceGroups: []common.OrderedObj{common.MakeStandardResourceGroup("rf-hw-pool", 128, 512, common.IntPtr(32), nil, nil)},
		}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-hw-gtlt", Namespace: "ns-hw-gtlt", ClusterQueue: "cq-hw-gtlt"}),
	)

	var workflows, execs []common.OrderedObj
	addAffJob := func(name string, matchExprs []common.OrderedObj, prefRackZone string, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st101:job:ns-hw-gtlt/%s", name))
		wlName := fmt.Sprintf("job-%s-%s", name, uid[:5])
		ts := labelAnonFmtTS(arrSec)
		endTS := labelAnonFmtTS(arrSec + durSec)

		jobObj := common.Obj(
			common.K("apiVersion", "batch/v1"),
			common.K("kind", "Job"),
			common.K("metadata", common.Obj(
				common.K("name", name),
				common.K("namespace", "ns-hw-gtlt"),
				common.K("uid", uid),
				common.K("creationTimestamp", ts),
				common.K("labels", common.Obj(
					common.K("kueue.x-k8s.io/queue-name", "lq-hw-gtlt"),
					common.K("kueue.x-k8s.io/priority-class", "prio-hw-std"),
					common.K("corp.internal/workload-class", "gtlt-probe"),
				)),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("parallelism", 1),
				common.K("completions", 1),
				common.K("backoffLimit", 0),
				common.K("template", common.Obj(
					common.K("metadata", common.Obj(common.K("labels", common.Obj(common.K("corp.internal/workload-class", "gtlt-probe"))))),
					common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
						RestartPolicy: "Never",
						Affinity: common.Obj(
							common.K("nodeAffinity", common.Obj(
								common.K("requiredDuringSchedulingIgnoredDuringExecution", common.Obj(
									common.K("nodeSelectorTerms", []common.OrderedObj{
										common.Obj(common.K("matchExpressions", matchExprs)),
									}),
								)),
								common.K("preferredDuringSchedulingIgnoredDuringExecution", []common.OrderedObj{
									common.Obj(
										common.K("weight", 80),
										common.K("preference", common.Obj(
											common.K("matchExpressions", []common.OrderedObj{
												common.Obj(
													common.K("key", "corp.internal/rack-zone"),
													common.K("operator", "In"),
													common.K("values", []string{prefRackZone}),
												),
											}),
										)),
									),
								}),
							)),
						),
						ContainerName: "probe",
						Resources:     common.MakeResourceMap(16, 64, 4),
					})),
				)),
			)),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(ts, "New", "NotAdmitted", jobObj))
		execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:           wlName,
			Namespace:              "ns-hw-gtlt",
			OwnerKind:              "Job",
			OwnerName:              name,
			OwnerAPIVersion:        "batch/v1",
			LocalQueueName:         "lq-hw-gtlt",
			ClusterQueueName:       "cq-hw-gtlt",
			Priority:               common.IntPtr(500),
			PriorityClassName:      "prio-hw-std",
			CreationTime:           ts,
			AdmittedTime:           ts,
			EndTime:                endTS,
			DurationSec:            durSec,
			DurationStr:            fmtDurG(durSec),
			IncludePreemptedReason: true,
		})...)
	}

	for i := 0; i < 4; i++ {
		addAffJob(fmt.Sprintf("job-gen8-%02d", i), []common.OrderedObj{
			common.Obj(common.K("key", "hw.example.com/gpu-gen"), common.K("operator", "Gt"), common.K("values", []string{"7"})),
			common.Obj(common.K("key", "hw.example.com/rack-power-kw"), common.K("operator", "Lt"), common.K("values", []string{"120"})),
		}, "secret-rack-a", 0.1*float64(i), 14.0)
	}
	for i := 0; i < 2; i++ {
		addAffJob(fmt.Sprintf("job-gen6-%02d", i), []common.OrderedObj{
			common.Obj(common.K("key", "hw.example.com/gpu-gen"), common.K("operator", "Lt"), common.K("values", []string{"7"})),
		}, "secret-rack-b", 0.5+0.1*float64(i), 14.0)
	}
	for i := 0; i < 2; i++ {
		addAffJob(fmt.Sprintf("job-gen8-w2-%02d", i), []common.OrderedObj{
			common.Obj(common.K("key", "hw.example.com/gpu-gen"), common.K("operator", "Gt"), common.K("values", []string{"7"})),
		}, "secret-rack-a", 15.0+0.2*float64(i), 12.0)
	}

	return infra, workflows, execs
}

var (
	st99RoundTripMD = renderRoundTripMD(roundTripMDOpts{
		heading:          "Round-Trip `--scrape-hash-label-keys` & Exact-Domain `--scrape-allow-plain-labels` Verification Protocol",
		intro:            "Run Chamber A with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels \"hnc.x-k8s.io/*\" --scrape-dictionary-file`, verify that `hnc.x-k8s.io/included-namespace` stays plain while `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` label keys and values are anonymized consistently to `k-<32-hex>` / `h-<32-hex>`, then replay in a separate fresh Chamber B (`--port 16599`):",
		id:               "st99",
		slug:             "label-allowlist-hnc-and-selector-key-hashing",
		portA:            16499,
		portB:            16599,
		extraScrapeFlags: []string{"--scrape-hash-label-keys", `--scrape-allow-plain-labels "hnc.x-k8s.io/*"`},
		chamberAComment:  "Run Original Chamber A and scrape with allowlist + label-key hashing:",
		verifyComment:    "Verify zero leaks, exact-domain HNC allowlist, consistent k-<32hex> keys & mode 0600 dictionary:",
		pythonBody: `import json
from pathlib import Path

dict_path = Path("/tmp/st99-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st99-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st99-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st99-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "org-alpha.tree.hnc.x-k8s.io/depth", "org-beta.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone", "secret-zone-west",
    "custom.k8s.io/cluster-tier", "tier-gold",
    "corp.internal/pool-class", "tpu-alpha",
    "corp.internal/spread-ring", "ring-0",
    "corp.internal/dedicated-pool", "alpha-reserved",
    "corp.internal/rf-injected-taint", "injected-val",
    "corp.internal/workload-group", "hnc-batch",
    "corp.internal/spread-rev", "rev-1",
    "corp.internal/cohort-tag", "alpha-tag", "beta-tag",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext key/value leak(s) found: {found}"
assert '"hnc.x-k8s.io/included-namespace":"true"' in infra_txt, "Allowlisted exact-domain HNC label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
for key in (
    "org-alpha.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone",
    "custom.k8s.io/cluster-tier",
    "corp.internal/spread-ring",
    "corp.internal/spread-rev",
    "corp.internal/dedicated-pool",
    "corp.internal/workload-group",
):
    assert key in inv and inv[key].startswith("k-"), f"Missing k-<32hex> dictionary entry for {key}"
print(f"OK: 0 leaks; HNC exact-domain preserved; {sum(1 for k in dict_map if k.startswith('k-'))} hashed keys verified.")`,
	})

	st100RoundTripMD = renderRoundTripMD(roundTripMDOpts{
		heading:          "Round-Trip `--scrape-hash-label-keys` TAS `Topology` & Explicit Subdomain Allowlist Verification Protocol",
		intro:            "Run Chamber A with `--no-skip-initial-offset --scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels \"*.public.example.com/*\" --scrape-dictionary-file`, verify that `tier1.public.example.com/hw-class` stays plain while apex `public.example.com/internal-fleet`, `corp.internal/fabric-block`, and `corp.internal/rack-slice` are hashed consistently across `Node`, `Topology`, `t0` `PodGroup` `TopologyAssignment`, and `JobSet` TAS annotations (while `kubernetes.io/hostname` stays plain as the lowest `Topology` level key), then replay in a separate fresh Chamber B (`--port 16600`):",
		id:               "st100",
		slug:             "label-key-hashing-tas-topology-and-annotations",
		portA:            16500,
		portB:            16600,
		extraRunFlag:     "--no-skip-initial-offset",
		extraScrapeFlags: []string{"--scrape-hash-label-keys", `--scrape-allow-plain-labels "*.public.example.com/*"`},
		chamberAComment:  "Run Original Chamber A and scrape with subdomain allowlist + label-key hashing:",
		verifyComment:    "Verify zero leaks, subdomain vs apex allowlist, Topology & TAS annotation key consistency:",
		pythonBody: `import json
from pathlib import Path

dict_path = Path("/tmp/st100-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st100-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st100-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st100-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "corp.internal/fabric-block", "corp.internal/rack-slice",
    "public.example.com/internal-fleet", "secret-fleet-9",
    "blk-0", "blk-1", "rack-0", "rack-1", "rack-2", "rack-3",
    "topo-corp-fabric", "rf-corp-tas", "cq-corp-tas", "ns-corp-tas",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"tier1.public.example.com/hw-class":"tpu-v7x"' in infra_txt, "Subdomain allowlist label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
k_fabric = inv["corp.internal/fabric-block"]
k_rack = inv["corp.internal/rack-slice"]
assert k_fabric.startswith("k-") and k_rack.startswith("k-")

infra_recs = [json.loads(ln) for ln in infra_txt.splitlines() if ln.strip()]
topos = [r["payload"] for r in infra_recs if r.get("eventType") == "New" and r.get("payload", {}).get("kind") == "Topology"]
assert len(topos) == 1
assert [lv["nodeLabel"] for lv in topos[0]["spec"]["levels"]] == [k_fabric, k_rack, "kubernetes.io/hostname"]
assert f'"kueue.x-k8s.io/podset-required-topology":"{k_rack}"' in wf_txt
assert f'"kueue.x-k8s.io/podset-preferred-topology":"{k_fabric}"' in wf_txt
print(f"OK: 0 leaks; TAS Topology ({k_fabric}, {k_rack}, kubernetes.io/hostname) & subdomain allowlist verified.")`,
	})

	st101RoundTripMD = renderRoundTripMD(roundTripMDOpts{
		heading:          "Negative (`Gt`/`Lt` Fail-Fast) & Positive Allowlisted Round-Trip Verification Protocol",
		intro:            "First verify that scraping `st101` in allowlist mode **without** allowlisting `hw.example.com/gpu-gen` / `hw.example.com/rack-power-kw` fails loudly because `nodeAffinity` uses `Gt`/`Lt`. Then run Chamber A with `--scrape-allow-plain-labels \"hw.example.com/gpu-gen,hw.example.com/rack-power-kw\"`, verify numeric labels stay plain while `corp.internal/*` keys/values are anonymized, and replay in a separate fresh Chamber B (`--port 16601`):",
		id:               "st101",
		slug:             "label-allowlist-node-affinity-gt-lt-validation",
		portA:            16501,
		portB:            16601,
		extraScrapeFlags: []string{"--scrape-hash-label-keys", `--scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw"`},
		stepOffset:       1,
		preStepBlock: `# 1. Negative check: omit Gt/Lt keys from --scrape-allow-plain-labels -> MUST exit non-zero:
rm -rf /tmp/st101-neg
if ` + DefaultTestrunnerCmd + ` testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \
  --namespace kueue-optimizer-chamber-st101-neg \
  --port 16502 \
  --scrape-output-dir /tmp/st101-neg \
  --scrape-full-anonymization \
  --scrape-hash-label-keys > /tmp/st101-neg.log 2>&1; then
  echo "ERROR: expected scrape to fail on non-allowlisted nodeAffinity Gt/Lt!" >&2
  exit 1
fi
grep -E "nodeAffinity uses (Gt|Lt) operator on non-allowlisted label key" /tmp/st101-neg/scraper.log`,
		chamberAComment: "Positive check: allowlist the numeric Gt/Lt keys and scrape cleanly:",
		verifyComment:   "Verify plain Gt/Lt numeric keys/values + anonymized corp.internal/* keys/values + 0600 dictionary:",
		pythonBody: `from pathlib import Path
dict_path = Path("/tmp/st101-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st101-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st101-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st101-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = ["corp.internal/fleet-id", "fleet-gtlt", "corp.internal/rack-zone", "secret-rack-a", "secret-rack-b", "corp.internal/workload-class", "gtlt-probe"]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"hw.example.com/gpu-gen":"8"' in infra_txt and '"hw.example.com/rack-power-kw":"90"' in infra_txt
assert '"operator":"Gt","values":["7"]' in wf_txt and '"operator":"Lt","values":["120"]' in wf_txt
print("OK: Gt/Lt numeric keys/values preserved; all confidential corp.internal/* keys/values hashed.")`,
	})
)

func buildLabelAnonymization3Scenarios() []*ScenarioSpec {
	const cat = "21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)"
	inf99, wf99, ex99 := buildST99HNCAndSelectorKeyHashing()
	inf100, wf100, ex100 := buildST100TASTopologyAndSubdomainAllowlist()
	inf101, wf101, ex101 := buildST101NodeAffinityGtLt()

	return []*ScenarioSpec{
		{
			ScenarioID:       "st99",
			Slug:             "label-allowlist-hnc-and-selector-key-hashing",
			Category:         cat,
			Title:            "Label Allowlist & Key Hashing: HNC Exact Domain vs. Subdomains, Taints, Selectors & Spread",
			FeatureFocus:     "End-to-end `--hash-all-labels` + `--allow-plain-labels` (exact domain `hnc.x-k8s.io/*` vs. subdomain `<ns>.tree.hnc.x-k8s.io/depth`) + `--hash-label-keys` consistency across `Node`, `Namespace`, `ClusterQueue.spec.namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity` (`topologyKey`/`matchLabelKeys`/`mismatchLabelKeys`), and `topologySpreadConstraints`",
			SetupSummary:     "`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `topology.kubernetes.io/zone=secret-zone-west`, `custom.k8s.io/cluster-tier=tier-gold`, `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-0|1`, and two custom `NoSchedule` taints (`corp.internal/dedicated-pool=alpha-reserved`, `corp.internal/rf-injected-taint=injected-val`). `rf-hnc-tpu` sets `nodeLabels`, `nodeTaints`, and `tolerations`. Two HNC-style namespaces (`org-alpha-hnc`, `org-beta-hnc`) carry exact-domain `hnc.x-k8s.io/included-namespace=true` and subdomain `<ns>.tree.hnc.x-k8s.io/depth=1`, selected by `cq-hnc-alpha` and `cq-hnc-beta` (`16` TPU each, `StrictFIFO`). `4` `Job`s in `org-alpha-hnc` (`2×4` TPU each, `2` waves) and `2` `Job`s in `org-beta-hnc` (`2×4` TPU each) use `nodeSelector`, `tolerations`, `podAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), and `topologySpreadConstraints` (`topologyKey`, `matchLabelKeys`).",
			ExpectedBehavior: "Wave 1 (`alpha-job-00..01` + `beta-job-00..01`) fills `32/32` TPUs (`0s..14s`); `alpha-job-02..03` queue on `cq-hnc-alpha` and admit at `t=14s` (`wait ~13s`). Scraping with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels 'hnc.x-k8s.io/*'` keeps `hnc.x-k8s.io/included-namespace=true` plain while hashing `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` keys (`k-<32-hex>`) and values (`h-<32-hex>`) consistently across every object, replaying identically in Chamber B.",
			ExpectedMetrics: []string{
				"`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6`; `KWOK Pods Status: succeeded=12, failed=0` in both Chamber A and Chamber B.",
				"`Section 5.1`: `cq-hnc-alpha` runs `100%` (`16/16` TPUs) across both waves (`0s..26s`); `cq-hnc-beta` runs `100%` (`16/16` TPUs) during `0.5s..14.5s`.",
				"`Section 5.2`: Wave 1 (`4` jobs) admits immediately (`< 2.0s`); `alpha-job-02..03` wait `~12s–14s` for Wave 1 completion.",
				"`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
				"`Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~65%–75%`, matching across Chamber A and Chamber B.",
			},
			MustNotHappen: []string{
				"Subdomain HNC key `org-alpha.tree.hnc.x-k8s.io/depth` or `org-beta.tree.hnc.x-k8s.io/depth` left plaintext by `--allow-plain-labels 'hnc.x-k8s.io/*'`.",
				"Any `kubernetes.io/*` (`topology.kubernetes.io/zone`), `k8s.io/*` (`custom.k8s.io/cluster-tier`), or `corp.internal/*` key/value leaking in plaintext under allowlist + key hashing.",
				"Chamber B jobs stuck `Pending`/`Inadmissible` due to mismatched `k-<32-hex>` keys on `namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity`, or `topologySpreadConstraints`.",
			},
			Sec51Target:        "cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%",
			Sec52Target:        "Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)",
			Sec53Target:        "0 evictions",
			Sec54Target:        "~65%–75% (6 completed, 0 excluded)",
			InfraEvents:        inf99,
			WorkflowEvents:     wf99,
			ExecEvents:         ex99,
			ExtraAgentsSection: st99RoundTripMD,
		},
		{
			ScenarioID:       "st100",
			Slug:             "label-key-hashing-tas-topology-and-annotations",
			Category:         cat,
			Title:            "Label Key Hashing: Custom TAS `Topology`, `t0` `PodGroup` & Subdomain Allowlist",
			FeatureFocus:     "End-to-end `--hash-label-keys` consistency across custom TAS `Topology.spec.levels`, `t0` `PodGroup` `TopologyAssignment`, `JobSet` TAS annotations (`podset-required-topology`, `podset-preferred-topology`), preserved `kubernetes.io/hostname` lowest-level key, and explicit subdomain wildcard `--allow-plain-labels '*.public.example.com/*'` vs. apex `public.example.com/*`",
			CmdFlags:         "--no-skip-initial-offset",
			SetupSummary:     "`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) organized into custom 3-level `Topology` `topo-corp-fabric` (`corp.internal/fabric-block`, `corp.internal/rack-slice`, `kubernetes.io/hostname`), plus allowlisted subdomain label `tier1.public.example.com/hw-class=tpu-v7x` and non-allowlisted apex label `public.example.com/internal-fleet=secret-fleet-9`. `rf-corp-tas` binds `topo-corp-fabric` and both `nodeLabels` to `cq-corp-tas` (`32` TPU, `StrictFIFO`). At `t0`: pre-admitted TAS `PodGroup` `pg-t0-fabric-0` occupies `rack-0` (`kwok-node-0..1`, `14s`). Arrivals: `js-rack-00..02` (`t=1.0s..1.4s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), `js-rack-03` (`t=2.0s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), and `js-block-pref` (`t=15.0s`, `2×4` TPU, `10s`, `podset-preferred-topology: corp.internal/fabric-block`).",
			ExpectedBehavior: "`pg-t0-fabric-0` holds `rack-0` until `t=14s`; `js-rack-00..02` fill `rack-1..3` immediately (`< 2s`), forcing `js-rack-03` to wait `~11s–13s` until a rack frees; `js-block-pref` admits immediately at `t=15s`. Under `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels '*.public.example.com/*'`, `tier1.public.example.com/hw-class=tpu-v7x` stays plain while apex `public.example.com/internal-fleet` and both custom TAS level keys (`corp.internal/fabric-block`, `corp.internal/rack-slice`) are hashed identically to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (keeping `kubernetes.io/hostname` as the plain lowest-level key with hashed hostname values).",
			ExpectedMetrics: []string{
				"`t0 Bootstrapping Outline`: `Initial Kueue Workloads: 1 PodGroup(s) (2 pod(s))` in both Chamber A and Chamber B.",
				"`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6` (`1` `t0` `PodGroup` + `5` TAS `JobSet`s); `KWOK Pods Status: succeeded=12, failed=0`.",
				"`Section 5.1`: `cq-corp-tas` saturates `32/32` TPUs (`100%`) during `1.4s..13s`, drops to `16/32` during `15s..25s`, and returns to `0` at completion.",
				"`Section 5.2`: `js-rack-00..02` & `js-block-pref` admit in `< 2.0s`; `js-rack-03` waits `~11s–13s`.",
				"`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
				"`Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~58%–70%` across both chambers.",
			},
			MustNotHappen: []string{
				"Apex domain label `public.example.com/internal-fleet` accidentally matched by `--allow-plain-labels '*.public.example.com/*'`.",
				"Any plaintext leak of `corp.internal/fabric-block`, `corp.internal/rack-slice`, `blk-0`, `rack-0`, or `secret-fleet-9`.",
				"`Topology.spec.levels[-1]` hashing `kubernetes.io/hostname` (breaking Kueue `Topology` CRD CEL validation) or diverging from `JobSet` TAS annotation `k-<32-hex>` keys in Chamber B.",
			},
			Sec51Target:        "cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)",
			Sec52Target:        "js-rack-03 ~11s–13s; others < 2s",
			Sec53Target:        "0 evictions",
			Sec54Target:        "~58%–70% (6 completed, 0 excluded)",
			InfraEvents:        inf100,
			WorkflowEvents:     wf100,
			ExecEvents:         ex100,
			ExtraAgentsSection: st100RoundTripMD,
		},
		{
			ScenarioID:       "st101",
			Slug:             "label-allowlist-node-affinity-gt-lt-validation",
			Category:         cat,
			Title:            "Label Allowlist `nodeAffinity` `Gt`/`Lt` Fail-Fast Rejection & Allowlisted Replay",
			FeatureFocus:     "Strict fail-fast scrape error when `nodeAffinity` uses `Gt`/`Lt` on a non-allowlisted label key (`hw.example.com/gpu-gen`, `hw.example.com/rack-power-kw`), paired with positive allowlisted `--hash-label-keys` round-trip preserving numeric `Gt`/`Lt` labels while hashing confidential `corp.internal/*` keys/values",
			SetupSummary:     "`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `corp.internal/fleet-id=fleet-gtlt`: nodes `0..3` have `hw.example.com/gpu-gen=8`, `hw.example.com/rack-power-kw=90`, `corp.internal/rack-zone=secret-rack-a`; nodes `4..7` have `hw.example.com/gpu-gen=6`, `hw.example.com/rack-power-kw=150`, `corp.internal/rack-zone=secret-rack-b`. `rf-hw-pool` -> `cq-hw-gtlt` (`32` TPU, `BestEffortFIFO`) <- `ns-hw-gtlt/lq-hw-gtlt`. `8` `Job`s (`1×4` TPU each): `job-gen8-00..03` (`t=0..0.3s`, `14s`, required `gpu-gen Gt 7` & `rack-power-kw Lt 120`, preferred `rack-zone In [secret-rack-a]`), `job-gen6-00..01` (`t=0.5..0.6s`, `14s`, required `gpu-gen Lt 7`, preferred `rack-zone In [secret-rack-b]`), and `job-gen8-w2-00..01` (`t=15.0..15.2s`, `12s`, required `gpu-gen Gt 7`).",
			ExpectedBehavior: "Wave 1 places `4` `gen8` jobs on nodes `0..3` and `2` `gen6` jobs on nodes `4..7` (`24/32` TPUs = `75%`, `0s..14s`); Wave 2 places `2` `gen8` jobs on nodes `0..3` (`8/32` TPUs = `25%`, `15s..27s`). Scraping in allowlist mode WITHOUT allowlisting `hw.example.com/gpu-gen` & `hw.example.com/rack-power-kw` MUST abort immediately with a non-zero exit code citing `nodeAffinity uses Gt/Lt operator on non-allowlisted label key`. Scraping WITH `--scrape-allow-plain-labels 'hw.example.com/gpu-gen,hw.example.com/rack-power-kw'` keeps those numeric labels plain while hashing all `corp.internal/*` keys/values and replays cleanly in Chamber B.",
			ExpectedMetrics: []string{
				"`Negative Fail-Fast Gate`: Running with `--scrape-full-anonymization --scrape-hash-label-keys` (without `--scrape-allow-plain-labels`) MUST exit non-zero and log `nodeAffinity uses Gt` (or `Lt`) `operator on non-allowlisted label key`.",
				"`Lifecycle Completion (Positive)`: `Workloads Status: admitted=0, pending=0, finished=8`; `KWOK Pods Status: succeeded=8, failed=0` in both Chamber A and Chamber B.",
				"`Section 5.1`: `cq-hw-gtlt` runs at `75%` (`24/32` TPUs, `0.6s..14s`) then `25%` (`8/32` TPUs, `15.2s..27s`), AVG `~42%–55%`.",
				"`Section 5.2`: All `8` Jobs admit immediately (`< 2.0s`).",
				"`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
				"`Section 5.4`: `Qualifying Workloads: 8 (completed: 8, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~42%–55%`, matching across Chamber A and Chamber B.",
			},
			MustNotHappen: []string{
				"Scraper succeeding (exit `0`) when `hw.example.com/gpu-gen` or `hw.example.com/rack-power-kw` is omitted from `--scrape-allow-plain-labels`, or silently hashing `Gt`/`Lt` integer values into `h-<32-hex>` strings.",
				"Any plaintext leak of `corp.internal/fleet-id`, `fleet-gtlt`, `corp.internal/rack-zone`, `secret-rack-a`, `secret-rack-b`, or `gtlt-probe` in the positive anonymized scrape.",
				"Chamber B `kube-scheduler` rejecting or stalling `Gt`/`Lt` pods due to corrupted numeric label values.",
			},
			Sec51Target:        "cq-hw-gtlt 75% (0.6s..14s) -> 25% (15.2s..27s), AVG ~42%–55%",
			Sec52Target:        "All 8 jobs < 2s",
			Sec53Target:        "0 evictions",
			Sec54Target:        "~42%–55% (8 completed, 0 excluded)",
			InfraEvents:        inf101,
			WorkflowEvents:     wf101,
			ExecEvents:         ex101,
			ExtraAgentsSection: st101RoundTripMD,
		},
	}
}
