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

func makeAnonKWOKNode(idx, cpu, memGi int, tpu *int, extraLabels common.OrderedObj, extraTaints []common.OrderedObj) common.OrderedObj {
	name := fmt.Sprintf("kwok-node-%d", idx)
	labels := common.Obj(
		common.K("beta.kubernetes.io/arch", "amd64"),
		common.K("beta.kubernetes.io/os", "linux"),
		common.K("kubernetes.io/arch", "amd64"),
		common.K("kubernetes.io/hostname", name),
		common.K("kubernetes.io/os", "linux"),
		common.K("kubernetes.io/role", "agent"),
		common.K("node-role.kubernetes.io/agent", ""),
		common.K("type", "kwok"),
		common.K("kueue-optimizer.gke.io/node-role", "agent"),
	)
	if len(extraLabels) > 0 {
		labels.Merge(extraLabels)
	}
	node := common.MakeKWOKNode(common.KWOKNodeOptions{
		Name:         name,
		UID:          common.DetUID("node:" + name),
		Labels:       labels,
		CPU:          cpu,
		MemGi:        memGi,
		AccelCount:   tpu,
		IncludePhase: true,
	})
	if len(extraTaints) > 0 {
		spec, _ := node.GetObj("spec")
		specCopy := spec.Clone()
		var taints []common.OrderedObj
		if raw, ok := specCopy.Get("taints"); ok {
			if existing, ok := raw.([]common.OrderedObj); ok {
				taints = append(taints, existing...)
			}
		}
		taints = append(taints, extraTaints...)
		specCopy.Set("taints", taints)
		node.Set("spec", specCopy)
	}
	return node
}

func makeAnonNS(name string, extraLabels common.OrderedObj) common.OrderedObj {
	labels := common.Obj(common.K("kubernetes.io/metadata.name", name))
	if len(extraLabels) > 0 {
		labels.Merge(extraLabels)
	}
	return common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Namespace"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("ns:"+name)),
			common.K("labels", labels),
		)),
	)
}

func makeAnonRF(name string, nodeLabels common.OrderedObj, topologyName string) common.OrderedObj {
	spec := common.Obj(common.K("nodeLabels", nodeLabels.Clone()))
	if topologyName != "" {
		spec.Set("topologyName", topologyName)
	}
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "ResourceFlavor"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("rf:"+name)),
		)),
		common.K("spec", spec),
	)
}

func makeAnonWPC(name string, value int) common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "WorkloadPriorityClass"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("wpc:"+name)),
		)),
		common.K("value", value),
	)
}

func makeAnonLQ(namespace, name, clusterQueue string) common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "LocalQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", namespace),
			common.K("uid", common.DetUID(fmt.Sprintf("lq:%s/%s", namespace, name))),
		)),
		common.K("spec", common.Obj(common.K("clusterQueue", clusterQueue))),
	)
}

func buildST98DeploymentNSSelector() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	for i := 0; i < 4; i++ {
		infra = append(infra, fullAnonInfraNew(makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), nil, nil), 0.0))
	}
	infra = append(infra,
		fullAnonInfraNew(makeAnonNS("app-finance-serving", common.Obj(common.K("team", "finance-core"))), 0.0),
		fullAnonInfraNew(makeAnonNS("app-finance-batch", common.Obj(common.K("team", "finance-core"))), 0.0),
		fullAnonInfraNew(makeAnonRF("rf-finance-tpu", common.Obj(common.K("type", "kwok")), ""), 0.0),
		fullAnonInfraNew(makeAnonWPC("prio-prod", 500), 0.0),
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", "cq-finance-prod"), common.K("uid", common.DetUID("cq:cq-finance-prod")))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj(
					common.K("matchLabels", common.Obj(common.K("team", "finance-core"))),
					common.K("matchExpressions", []common.OrderedObj{
						common.Obj(
							common.K("key", "kubernetes.io/metadata.name"),
							common.K("operator", "In"),
							common.K("values", []string{"app-finance-serving", "app-finance-batch"}),
						),
					}),
				)),
				common.K("queueingStrategy", "StrictFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"), common.K("reclaimWithinCohort", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-finance-tpu"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "32")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "128Gi")),
									common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "8")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0),
		fullAnonInfraNew(makeAnonLQ("app-finance-serving", "lq-finance-serving", "cq-finance-prod"), 0.0),
		fullAnonInfraNew(makeAnonLQ("app-finance-batch", "lq-finance-batch", "cq-finance-prod"), 0.0),
	)

	t0 := fullAnonFmtTS(0.0)
	depUID := common.DetUID("st98:deployment:app-finance-serving/dep-risk-scorer")
	depRes := common.Obj(common.K("cpu", "8"), common.K("memory", "32Gi"), common.K("google.com/tpu", "2"))

	makeDepEvent := func(offsetSec float64, eventType, wlState string, replicas, readyReplicas int, templateHash string, updateTypes []string) common.OrderedObj {
		payload := common.Obj(
			common.K("objectKind", "Deployment"),
			common.K("name", "dep-risk-scorer"),
			common.K("namespace", "app-finance-serving"),
			common.K("creationTime", t0),
			common.K("localQueueName", "lq-finance-serving"),
			common.K("replicas", replicas),
			common.K("readyReplicas", readyReplicas),
			common.K("paused", false),
			common.K("templateHash", templateHash),
		)
		if updateTypes != nil {
			payload.Set("updateTypes", updateTypes)
		}
		payload.Set("object", common.Obj(
			common.K("apiVersion", "apps/v1"),
			common.K("kind", "Deployment"),
			common.K("metadata", common.Obj(
				common.K("name", "dep-risk-scorer"),
				common.K("namespace", "app-finance-serving"),
				common.K("uid", depUID),
				common.K("creationTimestamp", t0),
				common.K("labels", common.Obj(
					common.K("app", "dep-risk-scorer"),
					common.K("kueue.x-k8s.io/queue-name", "lq-finance-serving"),
					common.K("kueue.x-k8s.io/priority-class", "prio-prod"),
					common.K("owner", "carol"),
					common.K("team", "finance-core"),
				)),
			)),
			common.K("spec", common.Obj(
				common.K("replicas", replicas),
				common.K("paused", false),
				common.K("strategy", common.Obj(
					common.K("type", "RollingUpdate"),
					common.K("rollingUpdate", common.Obj(common.K("maxUnavailable", 1), common.K("maxSurge", 0))),
				)),
				common.K("selector", common.Obj(common.K("matchLabels", common.Obj(common.K("app", "dep-risk-scorer"))))),
				common.K("template", common.Obj(
					common.K("metadata", common.Obj(
						common.K("labels", common.Obj(
							common.K("app", "dep-risk-scorer"),
							common.K("kueue.x-k8s.io/queue-name", "lq-finance-serving"),
							common.K("kueue.x-k8s.io/managed", "true"),
							common.K("kueue.x-k8s.io/priority-class", "prio-prod"),
							common.K("owner", "carol"),
							common.K("team", "finance-core"),
						)),
						common.K("annotations", common.Obj(
							common.K("kueue.x-k8s.io/pod-suspending-parent", "deployment"),
							common.K("kueue-optimizer.gke.io/template-hash", templateHash),
						)),
					)),
					common.K("spec", common.Obj(
						common.K("restartPolicy", "Always"),
						common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
						common.K("containers", []common.OrderedObj{
							common.Obj(
								common.K("name", "risk-serving"),
								common.K("image", "registry.k8s.io/pause:3.10"),
								common.K("resources", common.Obj(common.K("requests", depRes.Clone()), common.K("limits", depRes.Clone()))),
							),
						}),
					)),
				)),
			)),
		))
		return common.Obj(
			common.K("timestamp", fullAnonFmtTS(offsetSec)),
			common.K("eventType", eventType),
			common.K("workloadState", wlState),
			common.K("payload", payload),
		)
	}

	jobUID := common.DetUID("st98:job:app-finance-batch/job-eod-reconcile")
	jobWL := fmt.Sprintf("job-job-eod-reconcile-%s", jobUID[:5])
	t16 := fullAnonFmtTS(16.0)
	t18 := fullAnonFmtTS(18.0)
	t24 := fullAnonFmtTS(24.0)
	jobRes := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))

	workflows := []common.OrderedObj{
		makeDepEvent(0.0, "New", "NotAdmitted", 4, 0, "th-0000000000000001", nil),
		makeDepEvent(8.0, "Update", "Admitted", 4, 4, "th-0000000000000002", []string{"Upgrade"}),
		common.Obj(
			common.K("timestamp", t16),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "Job"),
				common.K("name", "job-eod-reconcile"),
				common.K("namespace", "app-finance-batch"),
				common.K("creationTime", t16),
				common.K("localQueueName", "lq-finance-batch"),
				common.K("object", common.Obj(
					common.K("apiVersion", "batch/v1"),
					common.K("kind", "Job"),
					common.K("metadata", common.Obj(
						common.K("name", "job-eod-reconcile"),
						common.K("namespace", "app-finance-batch"),
						common.K("uid", jobUID),
						common.K("creationTimestamp", t16),
						common.K("labels", common.Obj(
							common.K("kueue.x-k8s.io/queue-name", "lq-finance-batch"),
							common.K("kueue.x-k8s.io/priority-class", "prio-prod"),
							common.K("owner", "dave"),
							common.K("team", "finance-core"),
							common.K("project", "eod-ledger-close"),
						)),
					)),
					common.K("spec", common.Obj(
						common.K("suspend", true),
						common.K("parallelism", 1),
						common.K("completions", 1),
						common.K("backoffLimit", 0),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj(common.K("labels", common.Obj(
								common.K("app", "job-eod-reconcile"),
								common.K("owner", "dave"),
								common.K("team", "finance-core"),
								common.K("project", "eod-ledger-close"),
							)))),
							common.K("spec", common.Obj(
								common.K("restartPolicy", "Never"),
								common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
								common.K("containers", []common.OrderedObj{
									common.Obj(
										common.K("name", "reconciler"),
										common.K("image", "registry.k8s.io/pause:3.10"),
										common.K("resources", common.Obj(common.K("requests", jobRes.Clone()), common.K("limits", jobRes.Clone()))),
									),
								}),
							)),
						)),
					)),
				)),
			)),
		),
		makeDepEvent(18.0, "Update", "Admitted", 2, 4, "th-0000000000000002", []string{"ScaleDown"}),
		makeDepEvent(26.0, "Update", "NotAdmitted", 0, 0, "th-0000000000000002", []string{"ScaleDown", "StateTransition"}),
	}

	jobBaseExec := common.Obj(
		common.K("workloadName", jobWL),
		common.K("namespace", "app-finance-batch"),
		common.K("ownerKind", "Job"),
		common.K("ownerName", "job-eod-reconcile"),
		common.K("ownerAPIVersion", "batch/v1"),
		common.K("localQueueName", "lq-finance-batch"),
		common.K("clusterQueueName", "cq-finance-prod"),
		common.K("priority", 500),
		common.K("priorityClassName", "prio-prod"),
		common.K("creationTime", t16),
		common.K("admittedTime", t18),
	)
	jobFull := common.Obj(common.K("executionType", "Full"))
	jobFull.Merge(jobBaseExec)
	jobFull.Set("endTime", t24)
	jobFull.Set("executionDurationSeconds", common.PyFloat(6.0))
	jobFull.Set("executionDuration", "6s")

	execs := []common.OrderedObj{
		common.Obj(common.K("timestamp", t18), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", jobBaseExec.Clone())),
		common.Obj(common.K("timestamp", t24), common.K("eventType", "FullExecution"), common.K("workloadState", "Admitted"), common.K("payload", jobFull)),
	}
	return infra, workflows, execs
}

const st96RoundTripMD = "### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol\n\n" +
	"Run Chamber A with `--scrape-full-anonymization` and `--scrape-dictionary-file`, verify zero plaintext leaks across all three trace files and mode `0600` dictionary permissions, then replay the anonymized trace in a separate fresh Chamber B (`--port 16596`):\n\n" +
	"```bash\n" +
	"# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:\n" +
	"rm -rf /tmp/st96-anon /tmp/st96-dict.txt\n" +
	"./bin/kueue-optimizer testrunner testscenarios/self-tests/st96-full-anonymization-cohort-reclaim \\\n" +
	"  --namespace kueue-optimizer-chamber-st96 \\\n" +
	"  --port 16496 \\\n" +
	"  --scrape-output-dir /tmp/st96-anon \\\n" +
	"  --scrape-full-anonymization \\\n" +
	"  --scrape-dictionary-file /tmp/st96-dict.txt | tee /tmp/st96-orig.log\n\n" +
	"# 2. Verify zero plaintext leaks, mode 0600 permissions & the '<anonymized> <original>' dictionary:\n" +
	"python3 - <<'PY'\n" +
	"from pathlib import Path\n" +
	"dict_path = Path(\"/tmp/st96-dict.txt\")\n" +
	"mode = oct(dict_path.stat().st_mode & 0o777)\n" +
	"assert mode == \"0o600\", f\"Expected 0600 permissions on {dict_path}, got {mode}\"\n" +
	"tokens = [\n" +
	"    \"cohort-enterprise-ai\", \"rf-v7x-shared\", \"cq-research-gpu\", \"cq-ads-serving\",\n" +
	"    \"org-ml-research\", \"org-ads-ranking\", \"lq-research-main\", \"lq-ads-prod\",\n" +
	"    \"res-pretrain\", \"ads-eval\", \"rj-pretrain-worker\", \"rj-ads-eval\",\n" +
	"    \"kwok-node-\",\n" +
	"    \"alice\", \"research\", \"ai-research\", \"llm-pretrain-secret\", \"cc-4201\",\n" +
	"    \"bob\", \"ads-ranking\", \"monetization\", \"ctr-ranker-secret\", \"cc-7100\",\n" +
	"]\n" +
	"anon_text = \"\\n\".join(\n" +
	"    (Path(\"/tmp/st96-anon\") / f).read_text(encoding=\"utf-8\")\n" +
	"    for f in (\"infra.json\", \"workflows.json\", \"execution-time.json\")\n" +
	")\n" +
	"leaks = [t for t in tokens if t in anon_text]\n" +
	"assert not leaks, f\"Plaintext leak(s) found: {leaks}\"\n" +
	"dict_lines = dict_path.read_text(encoding=\"utf-8\").splitlines()\n" +
	"mapped = {line.split(\" \", 1)[1] for line in dict_lines if \" \" in line}\n" +
	"assert {\n" +
	"    \"cohort-enterprise-ai\", \"rf-v7x-shared\", \"cq-research-gpu\",\n" +
	"    \"org-ml-research\", \"lq-research-main\", \"kwok-node-0\",\n" +
	"} <= mapped\n" +
	"print(f\"OK: mode {mode}; 0 leaks across anonymized trace; dictionary has {len(dict_lines)} mappings.\")\n" +
	"PY\n\n" +
	"# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:\n" +
	"./bin/kueue-optimizer testrunner /tmp/st96-anon --dry-run\n" +
	"./bin/kueue-optimizer testrunner /tmp/st96-anon \\\n" +
	"  --namespace kueue-optimizer-chamber-st96-anon \\\n" +
	"  --port 16596 | tee /tmp/st96-anon.log\n\n" +
	"# 4. Verify zero leftover chambers on the host cluster:\n" +
	"kubectl get ns -l kueue-optimizer.gke.io/chamber=true\n" +
	"```"

const st97RoundTripMD = "### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol\n\n" +
	"Run Chamber A with `--no-skip-initial-offset`, `--scrape-full-anonymization`, and `--scrape-dictionary-file`, verify zero plaintext leaks while `infra-pods` stays plaintext, then replay the anonymized trace in a separate fresh Chamber B (`--port 16597`):\n\n" +
	"```bash\n" +
	"# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:\n" +
	"rm -rf /tmp/st97-anon /tmp/st97-dict.txt\n" +
	"./bin/kueue-optimizer testrunner testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 \\\n" +
	"  --no-skip-initial-offset \\\n" +
	"  --namespace kueue-optimizer-chamber-st97 \\\n" +
	"  --port 16497 \\\n" +
	"  --scrape-output-dir /tmp/st97-anon \\\n" +
	"  --scrape-full-anonymization \\\n" +
	"  --scrape-dictionary-file /tmp/st97-dict.txt | tee /tmp/st97-orig.log\n\n" +
	"# 2. Verify zero plaintext leaks, per-node unmanaged aggregate in 'infra-pods', anonymized flavors/nodes/topology, and dictionary:\n" +
	"python3 - <<'PY'\n" +
	"import json\n" +
	"from pathlib import Path\n" +
	"leaked_tokens = [\n" +
	"    \"rf-tpu-tas\", \"rf-cpu-gen4\", \"cq-vision-tas\", \"cq-cpu-etl\",\n" +
	"    \"lq-vision-jobs\", \"lq-etl-jobs\", \"tenant-vision-tas\", \"tenant-cpu-batch\",\n" +
	"    \"tas-7level-tree\", \"kwok-node-\",\n" +
	"    \"pg-t0-vision-0\", \"bg-monitor-agent-0\", \"vis-train-0\", \"vis-train-1\",\n" +
	"    \"etl-batch-0\", \"rj-vit-trainer\", \"maya-vision\", \"vision-lab\",\n" +
	"    \"foundation-vit-v3\", \"liam-data\", \"data-platform\", \"clickstream-etl\",\n" +
	"]\n" +
	"infra_txt = Path(\"/tmp/st97-anon/infra.json\").read_text(encoding=\"utf-8\")\n" +
	"wf_txt = Path(\"/tmp/st97-anon/workflows.json\").read_text(encoding=\"utf-8\")\n" +
	"exec_txt = Path(\"/tmp/st97-anon/execution-time.json\").read_text(encoding=\"utf-8\")\n" +
	"all_txt = \"\\n\".join((infra_txt, wf_txt, exec_txt))\n" +
	"leaks = [t for t in leaked_tokens if t in all_txt]\n" +
	"assert not leaks, f\"Plaintext leak(s) found: {leaks}\"\n" +
	"infra_recs = [json.loads(line) for line in infra_txt.splitlines() if line.strip()]\n" +
	"node_names = {\n" +
	"    rec[\"payload\"][\"metadata\"][\"name\"]\n" +
	"    for rec in infra_recs\n" +
	"    if rec.get(\"eventType\") == \"New\" and rec.get(\"payload\", {}).get(\"kind\") == \"Node\"\n" +
	"}\n" +
	"agg_pods = [\n" +
	"    rec[\"payload\"]\n" +
	"    for rec in infra_recs\n" +
	"    if rec.get(\"eventType\") == \"New\"\n" +
	"    and rec.get(\"payload\", {}).get(\"kind\") == \"Pod\"\n" +
	"    and rec.get(\"payload\", {}).get(\"namespace\") == \"infra-pods\"\n" +
	"    and str(rec.get(\"payload\", {}).get(\"name\", \"\")).startswith(\"unmanaged-pods-\")\n" +
	"]\n" +
	"assert agg_pods, \"Expected per-node unmanaged-pods-<hashed-node> aggregate in plaintext infra-pods!\"\n" +
	"assert any(\n" +
	"    p.get(\"aggregatedPodCount\") == 1\n" +
	"    and p.get(\"placement\") in node_names\n" +
	"    and p.get(\"name\") == f\"unmanaged-pods-{p.get('placement')}\"\n" +
	"    for p in agg_pods\n" +
	"), f\"Unexpected unmanaged-pods aggregate payload(s): {agg_pods}\"\n" +
	"dict_lines = Path(\"/tmp/st97-dict.txt\").read_text(encoding=\"utf-8\").splitlines()\n" +
	"mapped = {line.split(\" \", 1)[1] for line in dict_lines if \" \" in line}\n" +
	"assert {\n" +
	"    \"rf-tpu-tas\", \"rf-cpu-gen4\", \"cq-vision-tas\", \"cq-cpu-etl\",\n" +
	"    \"tenant-vision-tas\", \"tas-7level-tree\", \"kwok-node-0\", \"kwok-node-7\",\n" +
	"} <= mapped\n" +
	"assert \"infra-pods\" not in mapped, \"Preserved system namespace infra-pods should not be anonymized\"\n" +
	"assert \"bg-monitor-agent-0\" not in mapped, \"Out-of-scope infra-pods pod is aggregated per node, not hashed into dictionary\"\n" +
	"print(f\"OK: 0 leaks; infra-pods unmanaged-pods-* aggregate verified; dictionary has {len(dict_lines)} mappings.\")\n" +
	"PY\n\n" +
	"# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:\n" +
	"./bin/kueue-optimizer testrunner /tmp/st97-anon --no-skip-initial-offset --dry-run\n" +
	"./bin/kueue-optimizer testrunner /tmp/st97-anon \\\n" +
	"  --no-skip-initial-offset \\\n" +
	"  --namespace kueue-optimizer-chamber-st97-anon \\\n" +
	"  --port 16597 | tee /tmp/st97-anon.log\n\n" +
	"# 4. Verify zero leftover chambers:\n" +
	"kubectl get ns -l kueue-optimizer.gke.io/chamber=true\n" +
	"```"

const st98RoundTripMD = "### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol\n\n" +
	"Always pass matching `--duration 34s` in both Chamber A and Chamber B because `Deployment` workloads are long-running/event-driven. Verify zero plaintext leaks, consistent `ClusterQueue.spec.namespaceSelector` hashes, salted `templateHash`, and dictionary entries before replaying in Chamber B (`--port 16598`):\n\n" +
	"```bash\n" +
	"# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:\n" +
	"rm -rf /tmp/st98-anon /tmp/st98-dict.txt\n" +
	"./bin/kueue-optimizer testrunner testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector \\\n" +
	"  --duration 34s \\\n" +
	"  --namespace kueue-optimizer-chamber-st98 \\\n" +
	"  --port 16498 \\\n" +
	"  --scrape-output-dir /tmp/st98-anon \\\n" +
	"  --scrape-full-anonymization \\\n" +
	"  --scrape-dictionary-file /tmp/st98-dict.txt | tee /tmp/st98-orig.log\n\n" +
	"# 2. Verify zero plaintext leaks, consistent namespaceSelector hashes, salted templateHash & dictionary:\n" +
	"python3 - <<'PY'\n" +
	"import json\n" +
	"from pathlib import Path\n\n" +
	"leaked = [\n" +
	"    \"rf-finance-tpu\", \"cq-finance-prod\", \"app-finance-serving\", \"app-finance-batch\",\n" +
	"    \"lq-finance-serving\", \"lq-finance-batch\", \"finance-core\", \"dep-risk-scorer\",\n" +
	"    \"job-eod-reconcile\", \"kwok-node-\", \"carol\", \"dave\", \"eod-ledger-close\",\n" +
	"]\n" +
	"infra_path = Path(\"/tmp/st98-anon/infra.json\")\n" +
	"wf_path = Path(\"/tmp/st98-anon/workflows.json\")\n" +
	"exec_path = Path(\"/tmp/st98-anon/execution-time.json\")\n" +
	"all_txt = \"\\n\".join(p.read_text(encoding=\"utf-8\") for p in (infra_path, wf_path, exec_path))\n" +
	"found = [t for t in leaked if t in all_txt]\n" +
	"assert not found, f\"Plaintext leak(s) found: {found}\"\n\n" +
	"infra_recs = [json.loads(line) for line in infra_path.read_text(encoding=\"utf-8\").splitlines() if line.strip()]\n" +
	"ns_docs = {\n" +
	"    rec[\"payload\"][\"metadata\"][\"name\"]: rec[\"payload\"][\"metadata\"].get(\"labels\", {})\n" +
	"    for rec in infra_recs\n" +
	"    if rec.get(\"eventType\") == \"New\" and rec.get(\"payload\", {}).get(\"kind\") == \"Namespace\"\n" +
	"}\n" +
	"cq_docs = [\n" +
	"    rec[\"payload\"]\n" +
	"    for rec in infra_recs\n" +
	"    if rec.get(\"eventType\") == \"New\" and rec.get(\"payload\", {}).get(\"kind\") == \"ClusterQueue\"\n" +
	"]\n" +
	"assert len(cq_docs) == 1\n" +
	"nsel = cq_docs[0][\"spec\"][\"namespaceSelector\"]\n" +
	"team_hash = nsel[\"matchLabels\"][\"team\"]\n" +
	"in_vals = set(nsel[\"matchExpressions\"][0][\"values\"])\n" +
	"assert in_vals <= set(ns_docs), f\"namespaceSelector In values {in_vals} missing from Namespace names {set(ns_docs)}\"\n" +
	"for ns_name in in_vals:\n" +
	"    assert ns_docs[ns_name].get(\"team\") == team_hash\n" +
	"    assert ns_docs[ns_name].get(\"kubernetes.io/metadata.name\") == ns_name\n\n" +
	"dict_lines = Path(\"/tmp/st98-dict.txt\").read_text(encoding=\"utf-8\").splitlines()\n" +
	"mapped = {line.split(\" \", 1)[1] for line in dict_lines if \" \" in line}\n" +
	"assert {\n" +
	"    \"cq-finance-prod\", \"app-finance-serving\", \"app-finance-batch\",\n" +
	"    \"finance-core\", \"dep-risk-scorer\", \"job-eod-reconcile\", \"kwok-node-0\",\n" +
	"} <= mapped\n" +
	"print(f\"OK: 0 leaks; namespaceSelector & {len(dict_lines)} dictionary entries verified.\")\n" +
	"PY\n\n" +
	"# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:\n" +
	"./bin/kueue-optimizer testrunner /tmp/st98-anon --duration 34s --dry-run\n" +
	"./bin/kueue-optimizer testrunner /tmp/st98-anon \\\n" +
	"  --duration 34s \\\n" +
	"  --namespace kueue-optimizer-chamber-st98-anon \\\n" +
	"  --port 16598 | tee /tmp/st98-anon.log\n\n" +
	"# 4. Verify zero leftover chambers:\n" +
	"kubectl get ns -l kueue-optimizer.gke.io/chamber=true\n" +
	"```"

func buildFullAnonymization3Scenarios() []*ScenarioSpec {
	const cat = "20. Full Infrastructure & Queue Anonymization (--full-anonymization)"
	inf96, wf96, ex96 := buildST96CohortReclaim()
	inf97, wf97, ex97 := buildST97DualFlavorTAST0()
	inf98, wf98, ex98 := buildST98DeploymentNSSelector()

	return []*ScenarioSpec{
		{
			ScenarioID:       "st96",
			Slug:             "full-anonymization-cohort-reclaim",
			Category:         cat,
			Title:            "`--full-anonymization` Round-Trip: Multi-Namespace `Cohort` Borrowing & Reclaim",
			FeatureFocus:     "End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, non-system `Namespace`s, custom `ReplicatedJob` names, and sensitive org labels under classical cohort reclamation",
			RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st96-full-anonymization-cohort-reclaim",
			SetupSummary:     "`8` KWOK TPU nodes (`kwok-node-0`..`7`, `4` TPU / `16` CPU / `64Gi`, `pool=pool-prod-tpu`). Explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` omitting `fairSharing` (classical cohort preemption). `rf-v7x-shared`, `cohort-enterprise-ai`, `cq-research-gpu` & `cq-ads-serving` (`16` TPU each, `BestEffortFIFO`, `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`), `org-ml-research/lq-research-main` (`team=research, department=ai-research`), and `org-ads-ranking/lq-ads-prod` (`team=ads-ranking, department=monetization`). `8` `prio-batch-low` (`100`) `JobSet`s (`res-pretrain-00..07`, `t=0s..0.5s`, `4` TPU × `24s`, `rj-pretrain-worker`) and `4` `prio-train-high` (`1000`) `JobSet`s (`ads-eval-00..03`, `t=8.0s..8.15s`, `4` TPU × `10s`, `rj-ads-eval`).",
			ExpectedBehavior: "`res-pretrain-00..07` borrow `cq-ads-serving`'s idle `16` TPUs (`cq-research-gpu` at `200%` during `0s..8s`). At `t=8s`, `ads-eval-00..03` trigger `4` Cohort reclaims (`reclaimWithinCohort: Any`), leaving `cq-research-gpu`'s `16` nominal TPUs running; reclaimed jobs re-admit once `ads-eval-*` finish at `t=18s`. Scraping with `--scrape-full-anonymization --scrape-dictionary-file` must anonymize every queue, cohort, flavor, node (`kwok-node-*`), non-system namespace, workload, PodSet, and sensitive label while preserving priority classes, system namespaces, hardware node labels, and replay metrics in Chamber B.",
			ExpectedMetrics: []string{
				"`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=12`; `KWOK Pods Status: failed=0` in both Original Chamber A and Anonymized Chamber B.",
				"`Section 5.1`: `cq-research-gpu` peaks at `200%` (`0s..8s`), `cq-ads-serving` runs at `100%` (`8s..18s`), and `cohort-enterprise-ai` aggregate `AVG ~70%–85%` (dropping to `0` at completion), matching across Chamber A and Chamber B via the dictionary.",
				"`Section 5.2`: `prio-train-high` (`ads-eval-*`) wait **`< 2.5s`**; `prio-batch-low` records `8` initial admissions + `4` re-admissions (`12` total admissions).",
				"`Section 5.3`: **`4` Cohort reclaims** (`Preempted = 4` across the 12 workloads, evicting only the `4` borrowed slots).",
				"`Section 5.4`: `Qualifying Workloads: 12 (completed: 12, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~60%–75%`, matching across Chamber A and Chamber B.",
			},
			MustNotHappen: []string{
				"Plaintext leakage of `cohort-enterprise-ai`, `rf-v7x-shared`, `cq-research-gpu`, `cq-ads-serving`, `org-ml-research`, `org-ads-ranking`, `lq-research-main`, `lq-ads-prod`, `res-pretrain`, `ads-eval`, `rj-pretrain-worker`, `rj-ads-eval`, `kwok-node-`, `alice`, `research`, `ai-research`, `llm-pretrain-secret`, `cc-4201`, `bob`, `ads-ranking`, `monetization`, `ctr-ranker-secret`, or `cc-7100` in the anonymized scrape.",
				"Dictionary missing `ClusterQueue`/`Cohort`/`ResourceFlavor`/`LocalQueue`/`Namespace` entries or file permissions `!= 0600`.",
				"Chamber B failing `Workload`/`LocalQueue`/`ClusterQueue` lookup due to mismatched cross-reference anonymization.",
				"`Total Evictions = 0` or `prio-train-high` wait `> 10s` in Chamber B due to mismatched `Cohort.spec.resourceGroups[].flavors[].name` or `ClusterQueue.spec.cohortName`.",
			},
			Sec51Target:        "Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)",
			Sec52Target:        "prio-train-high < 2.5s; prio-batch-low 12 admissions",
			Sec53Target:        "4 Cohort reclaims (Preempted = 4)",
			Sec54Target:        "~60%–75% (12 completed, 0 excluded)",
			InfraEvents:        inf96,
			WorkflowEvents:     wf96,
			ExecEvents:         ex96,
			ExtraAgentsSection: st96RoundTripMD,
		},
		{
			ScenarioID:       "st97",
			Slug:             "full-anonymization-dual-flavor-tas-t0",
			Category:         cat,
			Title:            "`--full-anonymization` Round-Trip: Dual-Flavor 7-Level TAS, `t0` `PodGroup` & `infra-pods`",
			FeatureFocus:     "End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering dual heterogeneous `ResourceFlavor`s (`TPU TAS` + `CPU-only`), pre-admitted `t0` `PodGroup` `podSetAssignments[].flavors`, 7-level `Topology`, and preserved plaintext `infra-pods` namespace",
			RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset",
			SetupSummary:     "`8` KWOK nodes split into `2` pools: `kwok-node-0..3` (`pool-hw=tpu-v7x`, `4` TPU / `16` CPU / `64Gi`, 7-level `tas-7level-tree`: `b00-c00-p222-0` on `0..1`, `b00-c00-p222-1` on `2..3`) and `kwok-node-4..7` (`pool-hw=cpu-gen4`, `32` CPU / `128Gi`, `0` TPU). `rf-tpu-tas` -> `cq-vision-tas` (`16` TPU / `64` CPU / `256Gi`, `StrictFIFO`) <- `tenant-vision-tas/lq-vision-jobs`; `rf-cpu-gen4` -> `cq-cpu-etl` (`96` CPU / `384Gi`, `BestEffortFIFO`) <- `tenant-cpu-batch/lq-etl-jobs`. At `t0`: pre-admitted TAS `PodGroup` `pg-t0-vision-0` (`2` pods on `kwok-node-0..1`, `14s`, `podSetAssignments[].flavors` referencing `rf-tpu-tas`) and non-Kueue pod `bg-monitor-agent-0` in `infra-pods` on `kwok-node-7` (`32` CPU / `64Gi`, `20s`). Arrivals: `2` TAS `JobSet`s (`vis-train-0..1`, `t=1.0s, 1.2s`, `2×4` TPU, `12s`, `2x2x2-id`) and `4` CPU `Job`s (`etl-batch-0..3`, `t=2.0s, 2.2s, 2.4s, 4.0s`, `2×16` CPU, `12s`).",
			ExpectedBehavior: "`pg-t0-vision-0` holds `b00-c00-p222-0` until `t=14s`, so `vis-train-0` admits immediately onto `b00-c00-p222-1` while `vis-train-1` waits `~12s–13s`. `etl-batch-0..2` saturate `cq-cpu-etl` (`96/96` CPU) while `etl-batch-3` waits `~10s–11s`. `bg-monitor-agent-0` occupies `kwok-node-7` as an unmanaged `infra-pods` pod (`20s`). Under `--scrape-full-anonymization`, tenant namespaces, flavors, queues, workloads, `Node` names (`kwok-node-*`), and `Topology` (`tas-7level-tree`) are anonymized to `h-<32hex>`, while out-of-scope `infra-pods` pod `bg-monitor-agent-0` is aggregated per node into `unmanaged-pods-<hashed-node>` (`aggregatedPodCount: 1`) in plaintext `infra-pods`, and priority class `prio-std` plus hardware node labels stay plaintext.",
			ExpectedMetrics: []string{
				"`t0 Bootstrapping Outline`: `Initial Usage at Start: 3 running pod(s) (1 pre-admitted Kueue PodGroup workload(s) [2 pod(s)] + 1 non-Kueue pod(s) in 'infra-pods')` across `3/8` nodes (`kwok-node-0, kwok-node-1, kwok-node-7`) in both Chamber A and Chamber B.",
				"`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=7` (`1` `t0` `PodGroup` + `2` TAS `JobSet`s + `4` CPU `Job`s); `bg-monitor-agent-0` finishes cleanly; `failed=0`.",
				"`Section 5.1`: `cq-vision-tas` holds `16/16` TPUs during `1s..14s` and drops to `8/16` during `14s..26s`; `cq-cpu-etl` saturates `96/96` CPU during `2.4s..14s` before admitting `etl-batch-3`.",
				"`Section 5.2`: `vis-train-0` & `etl-batch-0..2` admit immediately (`< 2.0s`); `vis-train-1` waits `~12s–13s` for `pg-t0-vision-0`; `etl-batch-3` waits `~10s–11s` for `etl-batch-0`.",
				"`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
				"`Section 5.4`: `Qualifying Workloads: 7 (completed: 7, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; `1` completed `infra-pods` pod (`bg-monitor-agent-0`) credited toward cluster-wide `cpu`/`memory` saturation.",
			},
			MustNotHappen: []string{
				"`infra-pods` namespace anonymized (or listed in the dictionary), or `Initial Non-Kueue Running Pods: 0` in Chamber B.",
				"Plaintext leakage of `rf-tpu-tas`, `rf-cpu-gen4`, `cq-vision-tas`, `cq-cpu-etl`, `lq-vision-jobs`, `lq-etl-jobs`, `tenant-vision-tas`, `tenant-cpu-batch`, `tas-7level-tree`, `kwok-node-`, `pg-t0-vision-0`, `bg-monitor-agent-0`, `vis-train-0`, `vis-train-1`, `etl-batch-0`, `rj-vit-trainer`, `maya-vision`, `vision-lab`, `foundation-vit-v3`, `liam-data`, `data-platform`, or `clickstream-etl`.",
				"Chamber B `cq-cpu-etl` or `cq-vision-tas` failing admission due to `ResourceFlavor` mismatch or stripped `pool-hw` node label.",
				"`vis-train-1` admitting concurrently with `pg-t0-vision-0` (`wait < 3s`) due to `t0` `PodGroup` `topologyAssignment` / `podSetAssignments[].flavors` mismatch.",
			},
			Sec51Target:        "cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)",
			Sec52Target:        "vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s",
			Sec53Target:        "0 evictions",
			Sec54Target:        "7 completed + 1 infra-pods (0 excluded)",
			InfraEvents:        inf97,
			WorkflowEvents:     wf97,
			ExecEvents:         ex97,
			ExtraAgentsSection: st97RoundTripMD,
		},
		{
			ScenarioID:       "st98",
			Slug:             "full-anonymization-deployment-ns-selector",
			Category:         cat,
			Title:            "`--full-anonymization` Round-Trip: `namespaceSelector`, `Deployment` Upgrade & Batch `Job`",
			FeatureFocus:     "End-to-end `--full-anonymization` + `--dictionary-file` round-trip verifying `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`), salted `th-<16hex>` `Deployment` rolling `Upgrade` + `ScaleDown`, and cross-namespace batch `Job` admission",
			RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s",
			SetupSummary:     "`4` KWOK nodes (`kwok-node-0..3`, `4` TPU / `16` CPU / `64Gi`, `type=kwok`). `rf-finance-tpu`, `app-finance-serving` & `app-finance-batch` (`team=finance-core`), `cq-finance-prod` (`StrictFIFO`, `8` TPU / `32` CPU / `128Gi`) with `namespaceSelector` requiring `matchLabels: {team: finance-core}` AND `matchExpressions: kubernetes.io/metadata.name In [app-finance-serving, app-finance-batch]`. `t=0s`: `Deployment` `dep-risk-scorer` (`replicas: 4`, `2` TPU/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`, `th-0000000000000001`). `t=8s`: rolling `Upgrade` (`th-0000000000000002`). `t=16s`: batch `Job` `job-eod-reconcile` (`1×4` TPU, `6s`) in `app-finance-batch`. `t=18s`: `ScaleDown` (`4 -> 2`). `t=26s`: `ScaleDown` (`2 -> 0`). `--duration 34s`.",
			ExpectedBehavior: "`dep-risk-scorer` fills `8/8` TPUs at `t=0s` and performs a rolling `Upgrade` at `t=8s` (`4` v1 pods -> `4` v2 pods). `job-eod-reconcile` queues at `t=16s` and admits upon `ScaleDown 4 -> 2` at `t=18s` (`wait ~1.5s–3.5s`, runs `6s`). `ScaleDown 2 -> 0` retires remaining serving pods at `t=26s`. Under `--scrape-full-anonymization`, `namespaceSelector.matchLabels.team` and `matchExpressions[].values` for `kubernetes.io/metadata.name` must match the anonymized `Namespace` labels and names identically, and `templateHash` values must be re-keyed by HMAC salt without collapsing.",
			ExpectedMetrics: []string{
				"`Rollout & Lifecycle`: both Chamber A and Chamber B roll `dep-risk-scorer` across `4` v1 -> `4` v2 pods (`maxUnavailable: 1, maxSurge: 0`), unblock `job-eod-reconcile` on `ScaleDown 4 -> 2` (`t=18s`), and scale to `0` (`t=26s`).",
				"`Section 5.1`: `cq-finance-prod` (or its `h-<32hex>` alias) holds `100%` (`8/8` TPUs) during `0s..18s` (and `18s..24s` alongside `job-eod-reconcile`) and `0%` after `t=26s`.",
				"`Section 5.2`: `job-eod-reconcile` waits **`~1.5s–3.5s`** (`t=16s -> ~t=18s`); initial `dep-risk-scorer` v1 replicas admit immediately (`< 2s`).",
				"`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
				"`Section 5.4`: `active-at-end: 0`, `Excluded: 0`, `Unadmitted: 0`, matching `Completed Workloads` (`9+`: `4` v1 + `4` v2 + `1` batch `Job`) and TPU saturation across Chamber A and Chamber B.",
			},
			MustNotHappen: []string{
				"`job-eod-reconcile` or `dep-risk-scorer` staying `Pending` (`Inadmissible` due to `NamespaceSelector`) because `ClusterQueue.spec.namespaceSelector` diverged from anonymized `Namespace` names/labels.",
				"Rolling `Upgrade` in Chamber B creating `0` new `ReplicaSet` pods due to collapsed salted `templateHash` or mismatched `selector.matchLabels` / `spec.template.metadata.labels`.",
				"Batch `Job` admitting before `t=18s` `ScaleDown` because `Deployment` replicas failed admission.",
				"Plaintext leakage of `rf-finance-tpu`, `cq-finance-prod`, `app-finance-serving`, `app-finance-batch`, `lq-finance-serving`, `lq-finance-batch`, `finance-core`, `dep-risk-scorer`, `job-eod-reconcile`, `kwok-node-`, `carol`, `dave`, or `eod-ledger-close`.",
			},
			Sec51Target:        "100% (8/8 TPUs, 0s..24s) -> 0% after t=26s",
			Sec52Target:        "v1 < 2s; batch Job ~1.5s–3.5s",
			Sec53Target:        "0 evictions",
			Sec54Target:        "9+ completed (active=0, excluded=0)",
			InfraEvents:        inf98,
			WorkflowEvents:     wf98,
			ExecEvents:         ex98,
			ExtraAgentsSection: st98RoundTripMD,
		},
	}
}
