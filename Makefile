# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Makefile for deploying and evaluating isolated kueue-optimizer chambers inside a host Kubernetes cluster

NAMESPACE ?= kueue-optimizer-chamber-01
LOCAL_APISERVER_PORT ?= 16443
LOCAL_PROMETHEUS_PORT ?= 19090
PROMETHEUS_SCRAPE_INTERVAL ?=
ADHOC_ONLY ?= 0
BUILD_ARGS ?=
MULTIKUEUE_NAMESPACE_PREFIX ?= kueue-optimizer-mk
MULTIKUEUE_PREFIX ?= $(MULTIKUEUE_NAMESPACE_PREFIX)
WORKER_COUNT ?= 3
WORKERS ?= $(WORKER_COUNT)
NODE_COUNT ?= 8
NODES ?= $(NODE_COUNT)
JOBSET_COUNT ?= 60
JOBSETS ?= $(JOBSET_COUNT)
SCRAPER_IMAGE ?= kueue-cluster-scraper:local

NAMESPACE_FLAG = $(if $(filter command line environment,$(origin NAMESPACE)),--namespace "$(NAMESPACE)")
SCRAPE_INTERVAL_FLAG = $(if $(strip $(PROMETHEUS_SCRAPE_INTERVAL)),--scrape-interval $(strip $(PROMETHEUS_SCRAPE_INTERVAL)))
EFFECTIVE_SCRAPE_INTERVAL = $(or $(strip $(PROMETHEUS_SCRAPE_INTERVAL)),10s)
_CHAMBER_FLAGS := --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG)
_MK_COMMON_FLAGS := --namespace-prefix $(MULTIKUEUE_PREFIX) --workers $(WORKERS) --base-port $(LOCAL_APISERVER_PORT)

ifeq ($(ADHOC_ONLY),1)
_RENDER_ADHOC_FLAG := --adhoc-only
else
_RENDER_ADHOC_FLAG :=
endif

.PHONY: help
help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m [NAMESPACE=$(NAMESPACE)]\n\nTargets:\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-24s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

.PHONY: set-namespace
set-namespace: ## Update the target namespace and Prometheus scrape interval in Kustomize manifests
	@PYTHONPATH=./deploy/scripts python3 -m chamber.upstream_manifests set-namespace --deploy-dir ./deploy --namespace "$(NAMESPACE)" --scrape-interval "$(EFFECTIVE_SCRAPE_INTERVAL)"

.PHONY: generate
generate: ## Regenerate manifests and configs from ./kwok, ./kueue, and ./jobset for NAMESPACE (PKI is generated ad-hoc at deploy time)
	NAMESPACE=$(NAMESPACE) PROMETHEUS_SCRAPE_INTERVAL=$(EFFECTIVE_SCRAPE_INTERVAL) ./deploy/scripts/generate.sh

.PHONY: build
build: ## Render the full Kustomize manifest to stdout (reads cluster PKI/ports; set ADHOC_ONLY=1 for offline render)
	@./deploy/scripts/chamber_common.py render $(_CHAMBER_FLAGS) --with-sample-queues $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: build-base
build-base: ## Render the base Kustomize manifest (without sample queues) to stdout (set ADHOC_ONLY=1 for offline render)
	@./deploy/scripts/chamber_common.py render $(_CHAMBER_FLAGS) $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: deploy
deploy: ## Deploy the kueue-optimizer chamber (with sample queues) into NAMESPACE
	./deploy/scripts/chamber_common.py apply $(_CHAMBER_FLAGS) --with-sample-queues

.PHONY: deploy-base
deploy-base: ## Deploy only the base kueue-optimizer chamber into NAMESPACE
	./deploy/scripts/chamber_common.py apply $(_CHAMBER_FLAGS)

.PHONY: wait
wait: ## Wait for all chamber control-plane components to become Available in NAMESPACE
	kubectl -n $(NAMESPACE) wait --for=condition=Available --timeout=300s \
		deployment/kwok-registry \
		deployment/kwok-etcd \
		deployment/kwok-kube-apiserver \
		deployment/kwok-kube-controller-manager \
		deployment/kwok-kube-scheduler \
		deployment/kwok-controller \
		deployment/jobset-controller-manager \
		deployment/kueue-controller-manager \
		deployment/prometheus

.PHONY: undeploy
undeploy: ## Remove the kueue-optimizer chamber from NAMESPACE (verifies chamber ownership label)
	./deploy/scripts/chamber_common.py delete --namespace $(NAMESPACE)

.PHONY: local-kubeconfig
local-kubeconfig: ## Generate ./kwok-$(NAMESPACE).kubeconfig from cluster Secret/kwok-pki (or ad-hoc) for use with `make port-forward`
	./deploy/scripts/chamber_common.py local-kubeconfig --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT)

.PHONY: port-forward
port-forward: local-kubeconfig ## Port-forward the chamber kwok-kube-apiserver in NAMESPACE to localhost:$(LOCAL_APISERVER_PORT)
	kubectl -n $(NAMESPACE) port-forward svc/kwok-kube-apiserver $(LOCAL_APISERVER_PORT):6443

.PHONY: port-forward-prometheus
port-forward-prometheus: ## Port-forward the chamber Prometheus HTTP query interface to localhost:$(LOCAL_PROMETHEUS_PORT)
	kubectl -n $(NAMESPACE) port-forward svc/prometheus $(LOCAL_PROMETHEUS_PORT):9090

.PHONY: demo
demo: ## Run the synthetic demo (deploy chamber, 10x 4CPU/16Gi nodes, StrictFIFO ClusterQueue, and 20 JobSets)
	./deploy/scripts/demo.py $(_CHAMBER_FLAGS) $(DEMO_ARGS)

.PHONY: demo-clean
demo-clean: ## Tear down the chamber deployed by the demo in NAMESPACE
	./deploy/scripts/demo.py --cleanup --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(DEMO_ARGS)

.PHONY: multikueue-demo
multikueue-demo: ## Deploy 1 management + WORKER_COUNT/WORKERS workers (NODE_COUNT/NODES x 4 CPU each, default 3 x 8), run JOBSET_COUNT/JOBSETS JobSets, and aggregate stats
	./deploy/scripts/multikueue_demo.py $(_MK_COMMON_FLAGS) --nodes $(NODES) --jobsets $(JOBSETS) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-setup
multikueue-setup: ## Spin up and connect 1 management + WORKER_COUNT/WORKERS worker chambers (NODE_COUNT/NODES nodes each, --setup-only, leaves chambers running)
	./deploy/scripts/multikueue_demo.py --setup-only $(_MK_COMMON_FLAGS) --nodes $(NODES) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-demo-clean
multikueue-demo-clean: ## Tear down MultiKueue federation chambers for MULTIKUEUE_NAMESPACE_PREFIX/MULTIKUEUE_PREFIX, WORKER_COUNT/WORKERS, and LOCAL_APISERVER_PORT
	./deploy/scripts/multikueue_demo.py --cleanup $(_MK_COMMON_FLAGS) $(MULTIKUEUE_ARGS)

.PHONY: testrunner
testrunner: ## Replay a scraped test scenario (default: testscenarios/demo) per SCRAPER-SCHEMA.md (passes --namespace only when NAMESPACE is explicitly set)
	./deploy/scripts/testrunner.py $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(TESTRUNNER_ARGS)

.PHONY: testrunner-clean
testrunner-clean: ## Tear down chamber(s) deployed by testrunner (for MultiKueue scenarios, pass TESTRUNNER_ARGS="<mk-scenario-dir> --namespace-prefix <prefix> --base-port <port>")
	./deploy/scripts/testrunner.py --cleanup $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(TESTRUNNER_ARGS)

.PHONY: scraper-build
scraper-build: ## Build the Go Kubernetes & Kueue cluster scraper binary (./scraper/cluster-scraper)
	cd ./scraper && go build -o cluster-scraper .

.PHONY: scraper-image
scraper-image: ## Build the minimal non-root container image for in-cluster cluster-scraper deployment
	docker build -t $(SCRAPER_IMAGE) ./scraper

.PHONY: scraper-manifests-check
scraper-manifests-check: ## Verify all in-cluster scraper Kustomize overlays and copy-pod.yaml render valid YAML
	@printf '%s\n' \
		'import subprocess, yaml' \
		'from pathlib import Path' \
		'for target in ("scraper/deploy", "scraper/deploy/overlays/job", "scraper/deploy/overlays/deployment", "scraper/deploy/overlays/full-anonymization"):' \
		'    raw = subprocess.check_output(["kubectl", "kustomize", target], text=True)' \
		'    docs = [d for d in yaml.safe_load_all(raw) if d is not None]' \
		'    assert len(docs) >= 7, f"Expected >=7 docs in {target}, got {len(docs)}"' \
		'    kinds = {(d["kind"], (d.get("metadata") or {}).get("namespace", ""), (d.get("metadata") or {}).get("name", "")) for d in docs}' \
		'    assert ("Role", "kueue-system", "kueue-cluster-scraper-config") in kinds, f"kueue-system Role missing or re-namespaced in {target}"' \
		'    assert ("RoleBinding", "kueue-system", "kueue-cluster-scraper-config") in kinds, f"kueue-system RoleBinding missing or re-namespaced in {target}"' \
		'    assert ("PersistentVolumeClaim", "kueue-scraper", "kueue-scraper-data") in kinds, f"PVC missing in {target}"' \
		'    print(f"OK: {target} rendered {len(docs)} valid YAML documents.")' \
		'cp_docs = [d for d in yaml.safe_load_all(Path("scraper/deploy/copy-pod.yaml").read_text(encoding="utf-8")) if d is not None]' \
		'assert len(cp_docs) == 1 and cp_docs[0]["kind"] == "Pod"' \
		'print("OK: scraper/deploy/copy-pod.yaml validated.")' \
		| KUBECONFIG=/dev/null python3 -

.PHONY: scraper-test
scraper-test: ## Run race-enabled unit tests for the Go Kubernetes & Kueue cluster scraper
	cd ./scraper && go test -race -count=1 -v ./...

.PHONY: scraper-fmt-check
scraper-fmt-check: ## Verify all Go source files under ./scraper are formatted with gofmt
	@unformatted=$$(cd ./scraper && gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "ERROR: Unformatted Go file(s) in ./scraper:" >&2; \
		echo "$$unformatted" >&2; \
		echo "Run: cd ./scraper && gofmt -w ." >&2; \
		exit 1; \
	fi

.PHONY: self-tests
self-tests: ## Deterministically generate all 101 self-test scenario directories (st01-st101 JSONs, READMEs, and AGENTS.md)
	python3 ./testscenarios/self-tests/generate_self_test_suite.py
	python3 ./deploy/scripts/generate_scenario_readme.py --all --root ./testscenarios/self-tests

.PHONY: self-tests-check
self-tests-check: ## Verify generated self-test scenarios, top-level docs, and per-scenario READMEs are 100% in sync with zero drift
	python3 ./testscenarios/self-tests/generate_self_test_suite.py --check

.PHONY: self-tests-multikueue
self-tests-multikueue: ## Deterministically generate all 30 MultiKueue self-test scenario directories (mk01-mk30 JSONs, READMEs, and AGENTS.md)
	python3 ./testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py
	python3 ./deploy/scripts/generate_scenario_readme.py --all --root ./testscenarios/self-test-multikueue

.PHONY: self-tests-multikueue-check
self-tests-multikueue-check: ## Verify generated MultiKueue self-test scenarios, suite docs, and all per-cluster READMEs are 100% in sync with zero drift
	python3 ./testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check

.PHONY: sample-scrape-check
sample-scrape-check: ## Verify testscenarios/sample-scrape JSONL files match generate_scenario.py byte-for-byte
	python3 ./testscenarios/sample-scrape/generate_scenario.py --check

.PHONY: scenario-readmes-check
scenario-readmes-check: ## Verify all auto-generated scenario README.md summaries under testscenarios/ match their JSONL inputs
	python3 ./deploy/scripts/generate_scenario_readme.py --all --check

.PHONY: lint
lint: ## Run Ruff lint checks over Python tooling under deploy/scripts/ and testscenarios/
	ruff check deploy/scripts testscenarios

.PHONY: python-test
python-test: ## Run Python unit tests cleanly without touching any ambient kubeconfig
	KUBECONFIG=/dev/null python3 -m unittest discover -s deploy/scripts -p "test_*.py" -v

.PHONY: test
test: python-test scraper-test ## Run all Python and Go unit tests

.PHONY: drift-check
drift-check: ## Verify generated self-test, MultiKueue, and sample-scrape suites plus a single scenario README check pass
	KUBECONFIG=/dev/null python3 ./testscenarios/self-tests/generate_self_test_suite.py --check --skip-readmes
	KUBECONFIG=/dev/null python3 ./testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check --skip-readmes
	KUBECONFIG=/dev/null python3 ./testscenarios/sample-scrape/generate_scenario.py --check
	KUBECONFIG=/dev/null python3 ./deploy/scripts/generate_scenario_readme.py --all --check
	$(MAKE) scraper-manifests-check

define _KUSTOMIZE_CHECK_PY
import os, subprocess, yaml
make_bin = os.environ.get("MAKE", "make")
for tgt in ("build", "build-base"):
    raw = subprocess.check_output([make_bin, "-s", tgt, "ADHOC_ONLY=1"], text=True)
    assert "Note:" not in raw, f"Unexpected non-YAML Note: line on stdout of make {tgt}"
    docs = [d for d in yaml.safe_load_all(raw) if d is not None]
    assert len(docs) >= 20, f"Expected >=20 rendered YAML docs from make {tgt}, got {len(docs)}"
    for doc in docs:
        assert isinstance(doc, dict) and doc.get("apiVersion") and doc.get("kind"), (
            f"Malformed manifest document in make {tgt}: {doc!r}"
        )
    print(f"OK: make {tgt} ADHOC_ONLY=1 rendered {len(docs)} valid YAML documents.")
endef
export _KUSTOMIZE_CHECK_PY

.PHONY: kustomize-check
kustomize-check: ## Verify offline Kustomize renders pure valid YAML for build and build-base
	@KUBECONFIG=/dev/null MAKE="$(MAKE)" python3 -c "$$_KUSTOMIZE_CHECK_PY"

.PHONY: check
check: test lint scraper-fmt-check drift-check kustomize-check ## Run all unit tests, Ruff lint, Go format/vet, single-pass drift checks, and offline Kustomize render validation
	cd ./scraper && go vet ./...
