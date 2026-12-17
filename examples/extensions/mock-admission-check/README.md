# Mock AdmissionCheck Chamber Extension Example

This directory provides a self-contained example [`ChamberExtension`](extension.yaml) for `kueue-optimizer` single-cluster chambers.

It simulates a Kueue extension controller (`AdmissionCheck` + external CR) to help test admission latency, `PodSetUpdates` injection, and preemption/re-admission behavior under replayed cluster traces:

- Installs the [`mocktickets.mock.kueue-optimizer.gke.io`](crds/mocktickets.yaml) CRD into `kwok-kube-apiserver`.
- Applies `AdmissionCheck/mock-admission-check` ([`manifests/admission-check.yaml`](manifests/admission-check.yaml)) to `kwok-kube-apiserver`.
- Deploys [`mock-admission-check-controller`](deploy/controller.yaml) into the host chamber namespace wired to `kwok-kube-apiserver` via injected `Secret/kwok-pki` (`KUBECONFIG=/etc/kubernetes/pki/kubeconfig`) with `automountServiceAccountToken: false`.
- Attaches `AdmissionCheck/mock-admission-check` to all scenario `ClusterQueue`s (`attachToClusterQueues`) so existing traces automatically exercise the extension during admission and re-admission after preemption/eviction.
- Exposes Prometheus metrics (`mock_ac_checks_ready_total`, `mock_ac_tickets_created_total`, `mock_ac_tickets_deleted_total`, `mock_ac_active_tickets`) scraped by the chamber's Prometheus.

## Quick Start

```bash
# Build the unified Go CLI binary once (./bin/kueue-optimizer):
make build-cli

# Baseline saturation replay with the mock AdmissionCheck extension
./bin/kueue-optimizer testrunner \
  testscenarios/self-tests/st02-100pct-full-cluster-saturation \
  --extension examples/extensions/mock-admission-check \
  --resource-profile small \
  --speedup 2

# Cohort preemption / reclaim & re-admission replay with the mock AdmissionCheck extension
./bin/kueue-optimizer testrunner \
  testscenarios/self-tests/st96-full-anonymization-cohort-reclaim \
  --extension examples/extensions/mock-admission-check \
  --resource-profile small
```

## Adapting for Real Controllers (e.g. `kueue-compute-domain-controller`)

When testing a real controller in a `kueue-optimizer` chamber:

1. Point `spec.crds` at the controller's CRD manifests (for example `ComputeDomain` or `Slice`), `spec.bootstrapManifests` at any virtual `Namespace`/`Secret`/`WebhookConfiguration` objects required before `/readyz` turns ready (for example `kueue-tpu-ac`'s `slice-controller-system` namespace, webhook Secret, and `MutatingWebhookConfiguration` used by its cert-rotator), `spec.manifests` at the `AdmissionCheck` (and any parameter CRs, webhooks, or custom KWOK `Stage`s), and `spec.deployments` at its host `Deployment` + `Service`.
2. Omit any host `ServiceAccount`, `ClusterRole`, `ClusterRoleBinding`, `Role`, `RoleBinding`, or `Namespace` resources from `spec.deployments`: chamber controllers run against the virtual `kwok-kube-apiserver` via the automatically injected `Secret/kwok-pki` admin kubeconfig.
3. If your controller waits for another cluster component that does not run in the chamber (for example an NVIDIA DRA driver creating `ResourceClaimTemplate` objects for a `ComputeDomain`), deploy a lightweight companion stub `Deployment` in the same `ChamberExtension` `spec.deployments` list.
4. Use `--extension-image DEPLOYMENT=my-local-image:dev` to swap a locally built Docker image into a run; `kueue-optimizer testrunner` automatically stages local Docker images into the chamber's in-memory `kwok-registry`. `--extension-image` cannot be combined with `--skip-chamber-deploy` (a reused chamber keeps the extension images it was deployed with; re-run without `--skip-chamber-deploy`).
5. When running with `spec.bootstrapManifests`, note that `--cleanup-workloads` deletes virtual namespaces and `AdmissionCheck` objects created by `spec.bootstrapManifests`, which `--skip-chamber-deploy` does not re-apply; redeploy the chamber afterwards instead of reusing it with `--skip-chamber-deploy`.
