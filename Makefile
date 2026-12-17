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

KUEUE_OPTIMIZER_BIN ?= ./bin/kueue-optimizer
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

.PHONY: build-cli
build-cli: ## Build the unified Go kueue-optimizer CLI binary ($(KUEUE_OPTIMIZER_BIN))
	@go build -o $(KUEUE_OPTIMIZER_BIN) ./cmd/kueue-optimizer

.PHONY: set-namespace
set-namespace: build-cli ## Update the target namespace and Prometheus scrape interval in Kustomize manifests
	@$(KUEUE_OPTIMIZER_BIN) upstream-manifests set-namespace --deploy-dir ./deploy --namespace "$(NAMESPACE)" --scrape-interval "$(EFFECTIVE_SCRAPE_INTERVAL)"

.PHONY: generate
generate: build-cli ## Regenerate manifests and configs from ./kwok, ./kueue, and ./jobset for NAMESPACE (PKI is generated ad-hoc at deploy time)
	NAMESPACE=$(NAMESPACE) PROMETHEUS_SCRAPE_INTERVAL=$(EFFECTIVE_SCRAPE_INTERVAL) ./deploy/scripts/generate.sh

.PHONY: build
build: build-cli ## Render the full Kustomize manifest to stdout (reads cluster PKI/ports; set ADHOC_ONLY=1 for offline render)
	@$(KUEUE_OPTIMIZER_BIN) chamber render $(_CHAMBER_FLAGS) --with-sample-queues $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: build-base
build-base: build-cli ## Render the base Kustomize manifest (without sample queues) to stdout (set ADHOC_ONLY=1 for offline render)
	@$(KUEUE_OPTIMIZER_BIN) chamber render $(_CHAMBER_FLAGS) $(_RENDER_ADHOC_FLAG) $(BUILD_ARGS)

.PHONY: deploy
deploy: build-cli ## Deploy the kueue-optimizer chamber (with sample queues) into NAMESPACE
	$(KUEUE_OPTIMIZER_BIN) chamber apply $(_CHAMBER_FLAGS) --with-sample-queues

.PHONY: deploy-base
deploy-base: build-cli ## Deploy only the base kueue-optimizer chamber into NAMESPACE
	$(KUEUE_OPTIMIZER_BIN) chamber apply $(_CHAMBER_FLAGS)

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
undeploy: build-cli ## Remove the kueue-optimizer chamber from NAMESPACE (verifies chamber ownership label)
	$(KUEUE_OPTIMIZER_BIN) chamber delete --namespace $(NAMESPACE)

.PHONY: local-kubeconfig
local-kubeconfig: build-cli ## Generate ./kwok-$(NAMESPACE).kubeconfig from cluster Secret/kwok-pki (or ad-hoc) for use with `make port-forward`
	$(KUEUE_OPTIMIZER_BIN) chamber local-kubeconfig --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT)

.PHONY: port-forward
port-forward: local-kubeconfig ## Port-forward the chamber kwok-kube-apiserver in NAMESPACE to localhost:$(LOCAL_APISERVER_PORT)
	kubectl -n $(NAMESPACE) port-forward svc/kwok-kube-apiserver $(LOCAL_APISERVER_PORT):6443

.PHONY: port-forward-prometheus
port-forward-prometheus: ## Port-forward the chamber Prometheus HTTP query interface to localhost:$(LOCAL_PROMETHEUS_PORT)
	kubectl -n $(NAMESPACE) port-forward svc/prometheus $(LOCAL_PROMETHEUS_PORT):9090

.PHONY: demo
demo: build-cli ## Run the synthetic demo (deploy chamber, 10x 4CPU/16Gi nodes, StrictFIFO ClusterQueue, and 20 JobSets)
	$(KUEUE_OPTIMIZER_BIN) demo $(_CHAMBER_FLAGS) $(DEMO_ARGS)

.PHONY: demo-clean
demo-clean: build-cli ## Tear down the chamber deployed by the demo in NAMESPACE
	$(KUEUE_OPTIMIZER_BIN) demo --cleanup --namespace $(NAMESPACE) --port $(LOCAL_APISERVER_PORT) $(DEMO_ARGS)

.PHONY: multikueue-demo
multikueue-demo: build-cli ## Deploy 1 management + WORKER_COUNT/WORKERS workers (NODE_COUNT/NODES x 4 CPU each, default 3 x 8), run JOBSET_COUNT/JOBSETS JobSets, and aggregate stats
	$(KUEUE_OPTIMIZER_BIN) multikueue-demo $(_MK_COMMON_FLAGS) --nodes $(NODES) --jobsets $(JOBSETS) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-setup
multikueue-setup: build-cli ## Spin up and connect 1 management + WORKER_COUNT/WORKERS worker chambers (NODE_COUNT/NODES nodes each, --setup-only, leaves chambers running)
	$(KUEUE_OPTIMIZER_BIN) multikueue-demo --setup-only $(_MK_COMMON_FLAGS) --nodes $(NODES) $(SCRAPE_INTERVAL_FLAG) $(MULTIKUEUE_ARGS)

.PHONY: multikueue-demo-clean
multikueue-demo-clean: build-cli ## Tear down MultiKueue federation chambers for MULTIKUEUE_NAMESPACE_PREFIX/MULTIKUEUE_PREFIX, WORKER_COUNT/WORKERS, and LOCAL_APISERVER_PORT
	$(KUEUE_OPTIMIZER_BIN) multikueue-demo --cleanup $(_MK_COMMON_FLAGS) $(MULTIKUEUE_ARGS)

.PHONY: testrunner
testrunner: build-cli ## Replay a scraped test scenario (default: testscenarios/demo) per SCRAPER-SCHEMA.md (passes --namespace only when NAMESPACE is explicitly set)
	$(KUEUE_OPTIMIZER_BIN) testrunner $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(SCRAPE_INTERVAL_FLAG) $(TESTRUNNER_ARGS)

.PHONY: testrunner-clean
testrunner-clean: build-cli ## Tear down chamber(s) deployed by testrunner (for MultiKueue scenarios, pass TESTRUNNER_ARGS="<mk-scenario-dir> --namespace-prefix <prefix> --base-port <port>")
	$(KUEUE_OPTIMIZER_BIN) testrunner --cleanup $(NAMESPACE_FLAG) --port $(LOCAL_APISERVER_PORT) $(TESTRUNNER_ARGS)

.PHONY: scraper-build
scraper-build: ## Build the Go Kubernetes & Kueue cluster scraper binary (./scraper/cluster-scraper)
	cd ./scraper && go build -o cluster-scraper .

.PHONY: scraper-image
scraper-image: ## Build the minimal non-root container image for in-cluster cluster-scraper deployment
	docker build -t $(SCRAPER_IMAGE) ./scraper

.PHONY: scraper-manifests-check
scraper-manifests-check: build-cli ## Verify all in-cluster scraper Kustomize overlays and copy-pod.yaml render valid YAML
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) verify scraper-manifests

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
self-tests: build-cli ## Deterministically generate all 101 self-test scenario directories (st01-st101 JSONs, READMEs, and AGENTS.md)
	$(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests
	$(KUEUE_OPTIMIZER_BIN) scenario-readme --all --root ./testscenarios/self-tests

.PHONY: self-tests-check
self-tests-check: build-cli ## Verify generated self-test scenarios, top-level docs, and per-scenario READMEs are 100% in sync with zero drift
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests --check

.PHONY: self-tests-multikueue
self-tests-multikueue: build-cli ## Deterministically generate all 30 MultiKueue self-test scenario directories (mk01-mk30 JSONs, READMEs, and AGENTS.md)
	$(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests-multikueue
	$(KUEUE_OPTIMIZER_BIN) scenario-readme --all --root ./testscenarios/self-test-multikueue

.PHONY: self-tests-multikueue-check
self-tests-multikueue-check: build-cli ## Verify generated MultiKueue self-test scenarios, suite docs, and all per-cluster READMEs are 100% in sync with zero drift
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests-multikueue --check

.PHONY: sample-scrape-check
sample-scrape-check: build-cli ## Verify testscenarios/sample-scrape JSONL files match the sample-scrape generator byte-for-byte
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios sample-scrape --check

.PHONY: scenario-readmes
scenario-readmes: build-cli ## Regenerate all auto-generated scenario README.md summaries under testscenarios/
	$(KUEUE_OPTIMIZER_BIN) scenario-readme --all

.PHONY: scenario-readmes-check
scenario-readmes-check: build-cli ## Verify all auto-generated scenario README.md summaries under testscenarios/ match their JSONL inputs
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) scenario-readme --all --check

.PHONY: go-test
go-test: ## Run race-enabled Go unit tests across ./cmd, ./pkg, and ./internal without touching any ambient kubeconfig
	KUBECONFIG=/dev/null go test -race -count=1 ./...

.PHONY: fmt-check
fmt-check: scraper-fmt-check ## Verify all Go source files across ./cmd, ./pkg, ./internal, and ./scraper are formatted with gofmt
	@unformatted=$$(gofmt -l ./cmd ./pkg ./internal); \
	if [ -n "$$unformatted" ]; then \
		echo "ERROR: Unformatted Go file(s) in ./cmd, ./pkg, or ./internal:" >&2; \
		echo "$$unformatted" >&2; \
		echo "Run: gofmt -w ./cmd ./pkg ./internal" >&2; \
		exit 1; \
	fi

.PHONY: mod-tidy-check
mod-tidy-check: ## Verify root and ./scraper Go modules are tidy and build standalone with GOWORK=off
	KUBECONFIG=/dev/null GOWORK=off go mod tidy -diff
	cd ./scraper && KUBECONFIG=/dev/null GOWORK=off go mod tidy -diff
	KUBECONFIG=/dev/null GOWORK=off go build ./...
	cd ./scraper && KUBECONFIG=/dev/null GOWORK=off go build -o /dev/null .

.PHONY: vet
vet: ## Run go vet across the root module and ./scraper
	go vet ./...
	cd ./scraper && go vet ./...

.PHONY: test
test: go-test scraper-test ## Run all Go unit tests (root module and ./scraper)

.PHONY: drift-check
drift-check: build-cli ## Verify generated self-test, MultiKueue, and sample-scrape suites plus a single scenario README and scraper manifest check pass
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests --check --skip-readmes
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios self-tests-multikueue --check --skip-readmes
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) gen-scenarios sample-scrape --check
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) scenario-readme --all --check
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) verify scraper-manifests

.PHONY: kustomize-check
kustomize-check: build-cli ## Verify offline Kustomize renders pure valid YAML for build and build-base
	KUBECONFIG=/dev/null $(KUEUE_OPTIMIZER_BIN) verify kustomize

.PHONY: check
check: test fmt-check mod-tidy-check vet drift-check kustomize-check ## Run all Go unit tests, gofmt, standalone go.mod tidy/build, go vet, single-pass drift checks, and offline Kustomize render validation
