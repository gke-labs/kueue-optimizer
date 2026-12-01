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

NAMESPACE_FLAG = $(if $(filter command line environment,$(origin NAMESPACE)),--namespace "$(NAMESPACE)")
SCRAPE_INTERVAL_FLAG = $(if $(strip $(PROMETHEUS_SCRAPE_INTERVAL)),--scrape-interval $(strip $(PROMETHEUS_SCRAPE_INTERVAL)))
EFFECTIVE_SCRAPE_INTERVAL = $(or $(strip $(PROMETHEUS_SCRAPE_INTERVAL)),10s)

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
	@python3 -c 'import pathlib, re, sys; ns, iv = sys.argv[1], sys.argv[2]; \
		edits = [ \
			("./deploy/base/namespace.yaml", r"(?m)^  name: .*", lambda m: f"  name: {ns}"), \
			("./deploy/base/kustomization.yaml", r"(?m)^namespace: .*", lambda m: f"namespace: {ns}"), \
			("./deploy/overlays/with-sample-queues/kustomization.yaml", r"(?m)^namespace: .*", lambda m: f"namespace: {ns}"), \
			("./deploy/kustomization.yaml", r"(?m)^namespace: .*", lambda m: f"namespace: {ns}"), \
			("./deploy/base/config/prometheus.yaml", r"(?m)^([ \t]*(?:scrape|evaluation)_interval:).*", lambda m: f"{m.group(1)} {iv}"), \
		]; \
		[pathlib.Path(p).write_text(re.sub(pat, fn, pathlib.Path(p).read_text(encoding="utf-8")), encoding="utf-8") for p, pat, fn in edits]' \
		"$(NAMESPACE)" "$(EFFECTIVE_SCRAPE_INTERVAL)"

.PHONY: generate
generate: ## Regenerate manifests and configs from ./kwok, ./kueue, and ./jobset for NAMESPACE (PKI is generated ad-hoc at deploy time)
	NAMESPACE=$(NAMESPACE) PROMETHEUS_SCRAPE_INTERVAL=$(EFFECTIVE_SCRAPE_INTERVAL) ./deploy/scripts/generate.sh

.PHONY: build
build: ## Render the full Kustomize manifest to stdout (reads cluster PKI/ports; set ADHOC_ONLY=1 for offline render)
	@./deploy/scripts/chamber_common.py render --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) --with-sample-queues $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: build-base
build-base: ## Render the base Kustomize manifest (without sample queues) to stdout (set ADHOC_ONLY=1 for offline render)
	@./deploy/scripts/chamber_common.py render --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: deploy
deploy: ## Deploy the kueue-optimizer chamber (with sample queues) into NAMESPACE
	./deploy/scripts/chamber_common.py apply --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) --with-sample-queues

.PHONY: deploy-base
deploy-base: ## Deploy only the base kueue-optimizer chamber into NAMESPACE
	./deploy/scripts/chamber_common.py apply --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG)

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
	NAMESPACE=$(NAMESPACE) LOCAL_APISERVER_PORT=$(LOCAL_APISERVER_PORT) $(if $(strip $(PROMETHEUS_SCRAPE_INTERVAL)),PROMETHEUS_SCRAPE_INTERVAL=$(strip $(PROMETHEUS_SCRAPE_INTERVAL))) ./deploy/scripts/demo.py $(DEMO_ARGS)

.PHONY: demo-clean
demo-clean: ## Tear down the chamber deployed by the demo in NAMESPACE
	NAMESPACE=$(NAMESPACE) LOCAL_APISERVER_PORT=$(LOCAL_APISERVER_PORT) ./deploy/scripts/demo.py --cleanup $(DEMO_ARGS)

.PHONY: multikueue-demo
multikueue-demo: ## Deploy 1 management + WORKER_COUNT/WORKERS workers (NODE_COUNT/NODES x 4 CPU each, default 3 x 8), run JOBSET_COUNT/JOBSETS JobSets, and aggregate stats
	./deploy/scripts/multikueue_demo.py --namespace-prefix $(MULTIKUEUE_PREFIX) --workers $(WORKERS) --nodes $(NODES) --jobsets $(JOBSETS) --base-port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-setup
multikueue-setup: ## Spin up and connect 1 management + WORKER_COUNT/WORKERS worker chambers (NODE_COUNT/NODES nodes each, --setup-only, leaves chambers running)
	./deploy/scripts/multikueue_demo.py --setup-only --namespace-prefix $(MULTIKUEUE_PREFIX) --workers $(WORKERS) --nodes $(NODES) --base-port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-demo-clean
multikueue-demo-clean: ## Tear down MultiKueue federation chambers for MULTIKUEUE_NAMESPACE_PREFIX/MULTIKUEUE_PREFIX, WORKER_COUNT/WORKERS, and LOCAL_APISERVER_PORT
	./deploy/scripts/multikueue_demo.py --cleanup --namespace-prefix $(MULTIKUEUE_PREFIX) --workers $(WORKERS) --base-port $(LOCAL_APISERVER_PORT) $(MULTIKUEUE_ARGS)

.PHONY: testrunner
testrunner: ## Replay a scraped test scenario (default: testscenarios/demo) per SCRAPER-SCHEMA.md (passes --namespace only when NAMESPACE is explicitly set)
	./deploy/scripts/testrunner.py $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(TESTRUNNER_ARGS)

.PHONY: testrunner-clean
testrunner-clean: ## Tear down chamber(s) deployed by testrunner (for MultiKueue scenarios, pass TESTRUNNER_ARGS="<mk-scenario-dir> --namespace-prefix <prefix> --base-port <port>")
	./deploy/scripts/testrunner.py --cleanup $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(TESTRUNNER_ARGS)

.PHONY: scraper-build
scraper-build: ## Build the Go Kubernetes & Kueue cluster scraper binary (./scraper/cluster-scraper)
	cd ./scraper && go build -o cluster-scraper .

.PHONY: scraper-test
scraper-test: ## Run unit tests for the Go Kubernetes & Kueue cluster scraper
	cd ./scraper && go test -v ./...

.PHONY: self-tests
self-tests: ## Deterministically generate all 95 self-test scenario directories (st01-st95 JSONs, READMEs, and AGENTS.md)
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

.PHONY: scenario-readmes-check
scenario-readmes-check: ## Verify all auto-generated scenario README.md summaries under testscenarios/ match their JSONL inputs
	python3 ./deploy/scripts/generate_scenario_readme.py --all --check

.PHONY: lint
lint: ## Run Ruff lint checks over Python tooling under deploy/scripts/
	ruff check deploy/scripts

.PHONY: python-test
python-test: ## Run Python unit tests
	python3 -m unittest discover -s deploy/scripts -p "test_*.py" -v

.PHONY: test
test: python-test scraper-test ## Run all Python and Go unit tests

.PHONY: check
check: test lint ## Run all unit tests, Ruff lint, Go vet, self-test drift checks, and a single scenario README check pass
	cd ./scraper && go vet ./...
	python3 ./testscenarios/self-tests/generate_self_test_suite.py --check --skip-readmes
	python3 ./testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check --skip-readmes
	python3 ./deploy/scripts/generate_scenario_readme.py --all --check
