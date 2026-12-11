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

"""ChamberManager lifecycle orchestration, Prometheus scrape waiting, and live cluster status queries."""

from __future__ import annotations

import atexit
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
import json
import math
from pathlib import Path
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.request

import yaml

from chamber.constants import (
    CHAMBER_CORE_HEALTH_COMPONENTS,
    CHAMBER_DEPLOYMENTS,
    CHAMBER_NAMESPACE_LABEL_KEY,
    CHAMBER_NAMESPACE_LABEL_VALUE,
    DEFAULT_APISERVER_PORT,
    DEFAULT_KUEUE_IMAGE,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_RESOURCE_PROFILE,
    DEFAULT_SCRAPE_INTERVAL,
    DEPLOY_DIR,
    SCRIPT_DIR,
    validate_dns_label,
)
from chamber.extensions import (
    ChamberExtensionSpec,
    collect_extension_pki_sans,
    order_namespaces_first,
    patch_kustomization_extensions,
    patch_prometheus_extension_scrapes,
    render_extension_bootstrap_yaml,
    render_extension_host_manifests,
    substitute_ca_bundle_in_docs,
)
from chamber.k8s_client import ChamberK8sClientMixin
from chamber.manifests import (
    AdmissionFairSharingConfig,
    MultiKueueConfigSettings,
    WaitForPodsReadyConfig,
    match_yaml_section_field,
    parse_fair_sharing_strategies,
    parse_feature_gates_arg,
    patch_chamber_resource_profile,
    patch_kueue_admission_fair_sharing_config,
    patch_kueue_extra_configuration_fields,
    patch_kueue_fair_sharing_config,
    patch_kueue_feature_gates_config,
    patch_kueue_integrations_frameworks_config,
    patch_kueue_multikueue_config,
    patch_kueue_wait_for_pods_ready_config,
    patch_kustomize_kueue_image,
    patch_kustomization_namespace,
    patch_namespace_manifest,
    patch_prometheus_scrape_interval,
    patch_registry_manifest,
    reconcile_wait_for_pods_ready_feature_gates,
    render_kueue_controller_config,
    replace_yaml_section_field,
)
from chamber.parsers import (
    compute_prometheus_port,
    compute_registry_port,
    normalize_resource_profile,
    normalize_scrape_interval,
    parse_duration_seconds,
    resolve_kubeconfig_path,
)
from chamber.pki import _write_file_mode, ensure_pki_dir, inject_ca_bundle_into_manifests
from chamber.registry import ChamberRegistryMixin, _wait_localhost_port_free
from chamber.yaml_utils import docs_to_pretty_yaml


@dataclass(frozen=True)
class ComponentHealthStatus:
    """Health and container-restart summary for one chamber control-plane deployment."""

    deployment: str
    ready_pods: int
    total_pods: int
    restart_count: int
    pod_uids: tuple[str, ...] = ()


@dataclass(frozen=True)
class ChamberHealthSnapshot:
    """Point-in-time health snapshot of core chamber control-plane deployments."""

    components: dict[str, ComponentHealthStatus] = field(default_factory=dict)
    query_ok: bool = True
    error: str = ""


def _handle_termination_signal(signum: int, _frame: Any) -> None:
    """Convert SIGTERM/SIGHUP into SystemExit so finally/atexit cleanup runs."""
    try:
        signal.signal(signum, signal.SIG_DFL)
    except Exception:
        pass
    raise SystemExit(128 + signum)


def install_termination_signal_handlers() -> dict[signal.Signals, Any]:
    """Install SIGTERM/SIGHUP handlers on the main thread when still set to SIG_DFL.

    Returns a mapping from each modified signal to its previous handler so callers can restore
    process-global handlers via `restore_termination_signal_handlers()` or use the
    `termination_signal_handlers()` context manager.
    """
    previous: dict[signal.Signals, Any] = {}
    if threading.current_thread() is not threading.main_thread():
        return previous
    for sig_name in ("SIGTERM", "SIGHUP"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            cur = signal.getsignal(sig)
            if cur is signal.SIG_DFL:
                signal.signal(sig, _handle_termination_signal)
                previous[sig] = cur
        except (ValueError, OSError):
            pass
    return previous


def restore_termination_signal_handlers(previous: dict[signal.Signals, Any]) -> None:
    """Restore signal handlers previously returned by `install_termination_signal_handlers()`."""
    if threading.current_thread() is not threading.main_thread():
        return
    for sig, handler in previous.items():
        try:
            cur = signal.getsignal(sig)
            if cur in (_handle_termination_signal, signal.SIG_DFL):
                signal.signal(sig, handler)
        except (ValueError, OSError):
            pass


@contextmanager
def termination_signal_handlers() -> Iterator[dict[signal.Signals, Any]]:
    """Install SIGTERM/SIGHUP cleanup handlers for the duration of a block and restore prior handlers on exit."""
    previous = install_termination_signal_handlers()
    try:
        yield previous
    finally:
        restore_termination_signal_handlers(previous)


class ChamberDeployCancelledError(RuntimeError):
    """Raised when a chamber deployment aborts cooperatively because a sibling chamber failed."""


class _CompositeCancelEvent:
    """Cancellation view combining an optional external threading.Event with a local abort Event."""

    def __init__(self, *events: threading.Event | None) -> None:
        self._events = [ev for ev in events if ev is not None]

    def is_set(self) -> bool:
        return any(ev.is_set() for ev in self._events)

    def wait(self, timeout: float | None = None) -> bool:
        if not self._events:
            if timeout is not None and timeout > 0:
                time.sleep(timeout)
            return False
        if self.is_set():
            return True
        if len(self._events) == 1:
            return self._events[0].wait(timeout)
        deadline = None if timeout is None else (time.monotonic() + max(0.0, timeout))
        while True:
            if self.is_set():
                return True
            if deadline is not None:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return self.is_set()
                step = min(0.05, rem)
            else:
                step = 0.05
            if self._events[0].wait(step):
                return True


def _is_deployment_ready(dep_obj: dict[str, Any]) -> bool:
    if not dep_obj:
        return False
    raw_spec_reps = (dep_obj.get("spec") or {}).get("replicas")
    spec_reps = 1 if raw_spec_reps is None else int(raw_spec_reps)
    dep_st = dep_obj.get("status") or {}
    obs_gen = int(dep_st.get("observedGeneration") or 0)
    meta_gen = int(((dep_obj.get("metadata") or {}).get("generation")) or 1)
    total_reps = int(dep_st.get("replicas") or 0)
    upd_reps = int(dep_st.get("updatedReplicas") or 0)
    avail_reps = int(dep_st.get("availableReplicas") or 0)
    ready_reps = int(dep_st.get("readyReplicas") or 0)
    return (
        obs_gen >= meta_gen
        and upd_reps >= spec_reps
        and total_reps <= upd_reps  # no old-revision pods left (surge rollout still in progress otherwise)
        and avail_reps >= max(spec_reps, upd_reps)
        and ready_reps >= spec_reps
    )


class ChamberManager(ChamberK8sClientMixin, ChamberRegistryMixin):
    """Manages connection to the kueue-optimizer chamber in the host cluster and its KWOK apiserver."""

    _match_yaml_section_field = staticmethod(match_yaml_section_field)
    _replace_yaml_section_field = staticmethod(replace_yaml_section_field)
    _patch_chamber_resource_profile = staticmethod(patch_chamber_resource_profile)
    _patch_registry_manifest = staticmethod(patch_registry_manifest)
    _patch_kueue_fair_sharing_config = staticmethod(patch_kueue_fair_sharing_config)
    _patch_kueue_admission_fair_sharing_config = staticmethod(patch_kueue_admission_fair_sharing_config)
    _patch_kueue_wait_for_pods_ready_config = staticmethod(patch_kueue_wait_for_pods_ready_config)
    _patch_kueue_multikueue_config = staticmethod(patch_kueue_multikueue_config)
    _patch_kueue_feature_gates_config = staticmethod(patch_kueue_feature_gates_config)
    _patch_kueue_extra_configuration_fields = staticmethod(patch_kueue_extra_configuration_fields)
    _patch_kueue_integrations_frameworks_config = staticmethod(patch_kueue_integrations_frameworks_config)
    _patch_kustomize_kueue_image = staticmethod(patch_kustomize_kueue_image)

    def __init__(
        self,
        chamber_namespace: str,
        workload_namespace: str = "default",
        apiserver_port: int = DEFAULT_APISERVER_PORT,
        prometheus_port: int | None = None,
        scrape_interval: str = DEFAULT_SCRAPE_INTERVAL,
        kubeconfig_out: Path | str | None = None,
        registry_port: int | None = None,
        registry_memory_limit: str = DEFAULT_REGISTRY_MEMORY_LIMIT,
        resource_profile: str = DEFAULT_RESOURCE_PROFILE,
        kueue_image: str | None = None,
        kueue_build_dir: Path | str | None = None,
        enable_fair_sharing: bool = True,
        fair_sharing_strategies: tuple[str, ...] | list[str] | str | None = None,
        admission_fair_sharing: AdmissionFairSharingConfig | None = None,
        wait_for_pods_ready: WaitForPodsReadyConfig | None = None,
        multi_kueue_config: MultiKueueConfigSettings | None = None,
        kueue_feature_gates: dict[str, bool] | str | None = None,
        kueue_resources_config: dict[str, Any] | None = None,
        manage_jobs_without_queue_name: bool | None = None,
        kueue_integrations_frameworks: list[str] | tuple[str, ...] | str | None = None,
        extensions: Sequence[ChamberExtensionSpec] = (),
    ) -> None:
        self.chamber_namespace = validate_dns_label(chamber_namespace, "chamber namespace")
        self.workload_namespace = validate_dns_label(workload_namespace, "workload namespace")
        self.apiserver_port = apiserver_port
        self._explicit_prometheus_port = prometheus_port
        self.prometheus_port = compute_prometheus_port(apiserver_port, prometheus_port)
        self._explicit_registry_port = registry_port
        self.registry_port = compute_registry_port(apiserver_port, registry_port)
        self.registry_memory_limit = (registry_memory_limit or DEFAULT_REGISTRY_MEMORY_LIMIT).strip()
        self.resource_profile = normalize_resource_profile(resource_profile)
        self.kueue_image = (kueue_image or "").strip() or None
        self.kueue_build_dir = Path(kueue_build_dir).resolve() if kueue_build_dir else None
        self._resolved_kueue_image: str | None = None
        self.extensions: tuple[ChamberExtensionSpec, ...] = tuple(extensions)
        self._resolved_extension_images: dict[str, str] = {}
        self._skip_kueue_build: bool = False
        self._registry_port_resolved: bool = False
        self.enable_fair_sharing = bool(enable_fair_sharing)
        self.fair_sharing_strategies = parse_fair_sharing_strategies(fair_sharing_strategies)
        self.admission_fair_sharing = admission_fair_sharing
        self.wait_for_pods_ready = wait_for_pods_ready
        self.multi_kueue_config = multi_kueue_config
        self.kueue_feature_gates = parse_feature_gates_arg(kueue_feature_gates)
        self.kueue_resources_config = dict(kueue_resources_config) if kueue_resources_config else None
        self.manage_jobs_without_queue_name = manage_jobs_without_queue_name
        if isinstance(kueue_integrations_frameworks, str):
            raw_fws = [kueue_integrations_frameworks]
        elif kueue_integrations_frameworks:
            raw_fws = list(kueue_integrations_frameworks)
        else:
            raw_fws = []
        clean_fws = tuple(str(fw).strip() for fw in raw_fws if str(fw).strip())
        self.kueue_integrations_frameworks = clean_fws or None
        self._rendered_controller_manager_config_yaml: str | None = None
        self._effective_wfpr_config: WaitForPodsReadyConfig | None = None
        self._effective_feature_gates: dict[str, bool] = {}
        self.scrape_interval = normalize_scrape_interval(scrape_interval)
        self.kubeconfig_path = resolve_kubeconfig_path(self.chamber_namespace, kubeconfig_out)
        self._created_namespace_in_this_run: bool = False

        self._apiserver_pf_proc: subprocess.Popen[bytes] | None = None
        self._prom_pf_proc: subprocess.Popen[bytes] | None = None
        self._prom_pf_port: int | None = None
        self._registry_pf_proc: subprocess.Popen[bytes] | None = None
        self._registry_pf_port: int | None = None
        self._pf_lock = threading.Lock()
        self._init_lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = None
        self._tmp_deploy_dir: Path | None = None
        self._tmp_pki_dir: Path | None = None
        self._pki_source: str | None = None
        self._ssl_ctx: ssl.SSLContext | None = None
        self._tls_local = threading.local()
        self._conns_lock = threading.Lock()
        self._https_conns: set[Any] = set()
        atexit.register(self.close)

    @property
    def created_namespace_in_this_run(self) -> bool:
        """True only when this ChamberManager instance created a previously absent namespace during apply."""
        return self._created_namespace_in_this_run

    @property
    def extension_deployment_names(self) -> tuple[str, ...]:
        """Host Deployment names belonging to loaded ChamberExtensions."""
        return tuple(d for ext in self.extensions for d in ext.deployment_names)

    @property
    def health_components(self) -> dict[str, str]:
        """Map component/key -> Deployment name monitored during chamber replay health checks."""
        comps = dict(CHAMBER_CORE_HEALTH_COMPONENTS)
        for dep in self.extension_deployment_names:
            comps.setdefault(dep, dep)
        return comps

    def _inspect_chamber_namespace(self, *, action: str, refuse_prefix: str) -> dict[str, Any] | None:
        """Fetch target host namespace JSON and verify chamber ownership; return None if NotFound."""
        get_proc = self.host_kubectl(
            ["get", "namespace", "-o", "json", "--", self.chamber_namespace],
            check=False,
            timeout=30.0,
        )
        if get_proc.returncode != 0:
            err_msg = (get_proc.stderr or "").strip()
            if "notfound" in err_msg.lower() or "not found" in err_msg.lower():
                return None
            raise RuntimeError(
                f"Failed to inspect namespace '{self.chamber_namespace}' {action} "
                f"(exit {get_proc.returncode}): {err_msg}"
            )
        try:
            ns_obj = json.loads(get_proc.stdout or "{}")
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"Failed to parse namespace '{self.chamber_namespace}' JSON {action}: {exc}"
            ) from exc

        labels = ((ns_obj.get("metadata") or {}).get("labels")) or {}
        if labels.get(CHAMBER_NAMESPACE_LABEL_KEY) != CHAMBER_NAMESPACE_LABEL_VALUE:
            raise RuntimeError(
                f"{refuse_prefix} '{self.chamber_namespace}': "
                f"missing chamber ownership label ('{CHAMBER_NAMESPACE_LABEL_KEY}={CHAMBER_NAMESPACE_LABEL_VALUE}')."
            )
        return ns_obj

    def _ensure_namespace_safe_for_apply(self, *, record_creation: bool = True) -> bool:
        """Verify target host namespace before server-side apply.

        Returns True if the namespace already existed (and already carries the chamber ownership label),
        False if the namespace does not yet exist (recording creation when record_creation=True).
        Raises RuntimeError if the namespace already exists without `kueue-optimizer.gke.io/chamber=true`.
        """
        ns_obj = self._inspect_chamber_namespace(
            action="before apply",
            refuse_prefix="Refusing to deploy chamber into existing namespace",
        )
        if ns_obj is None:
            if record_creation:
                self._created_namespace_in_this_run = True
            return False
        return True

    def read_live_kueue_config_yaml(self) -> str | None:
        """Read ConfigMap/kueue-manager-config data['controller_manager_config.yaml'] from the host chamber namespace."""
        proc = self.host_kubectl(
            ["-n", self.chamber_namespace, "get", "configmap", "kueue-manager-config", "-o", "json"],
            check=False,
            timeout=15.0,
        )
        if proc.returncode != 0 or not proc.stdout:
            return None
        try:
            cm_obj = json.loads(proc.stdout)
        except json.JSONDecodeError:
            return None
        cfg_yaml = str(((cm_obj.get("data") or {}).get("controller_manager_config.yaml")) or "")
        return cfg_yaml if cfg_yaml.strip() else None

    def detect_live_fair_sharing_enabled(self) -> bool | None:
        """Read ConfigMap/kueue-manager-config in the chamber namespace to detect whether fairSharing is active."""
        cfg_yaml = self.read_live_kueue_config_yaml()
        if not cfg_yaml:
            return None
        try:
            cfg = yaml.safe_load(cfg_yaml)
        except Exception:
            return None
        if not isinstance(cfg, dict):
            return None
        fs = cfg.get("fairSharing")
        if fs is None:
            return False
        if isinstance(fs, dict):
            return fs.get("enable") is not False
        return False

    def sync_kueue_configuration_to_kwok_apiserver(self) -> None:
        """Mirror active ConfigMap/kueue-manager-config into `kueue-system` inside the chamber KWOK apiserver.

        Allows `cluster-scraper` connected to the chamber kubeconfig to discover and record the active
        `config.kueue.x-k8s.io/v1beta2` `Configuration` into `infra.json` identically to a vanilla cluster.
        """
        cfg_yaml = self._rendered_controller_manager_config_yaml or self.read_live_kueue_config_yaml()
        if not cfg_yaml:
            return
        ns_doc = {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "kueue-system"}}
        st_ns, _ = self.api_request("GET", "/api/v1/namespaces/kueue-system")
        if st_ns == 404:
            st_post_ns, raw_post_ns = self.api_request(
                "POST",
                "/api/v1/namespaces",
                body=json.dumps(ns_doc).encode("utf-8"),
                content_type="application/json",
            )
            if not (200 <= st_post_ns < 300 or st_post_ns == 409):
                raise RuntimeError(
                    self._format_k8s_api_error("POST", "/api/v1/namespaces", st_post_ns, raw_post_ns, obj=ns_doc)
                )
        cm_doc = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "kueue-manager-config", "namespace": "kueue-system"},
            "data": {"controller_manager_config.yaml": cfg_yaml},
        }
        cm_path = "/api/v1/namespaces/kueue-system/configmaps/kueue-manager-config"
        cm_collection_path = "/api/v1/namespaces/kueue-system/configmaps"
        st_get, raw_get = self.api_request("GET", cm_path)
        if st_get == 200 and raw_get:
            try:
                existing = json.loads(raw_get.decode("utf-8"))
                rv = (existing.get("metadata") or {}).get("resourceVersion")
                if rv:
                    cm_doc["metadata"]["resourceVersion"] = rv
            except Exception:
                pass
            st_put, raw_put = self.api_request(
                "PUT",
                cm_path,
                body=json.dumps(cm_doc).encode("utf-8"),
                content_type="application/json",
            )
            if not (200 <= st_put < 300):
                raise RuntimeError(self._format_k8s_api_error("PUT", cm_path, st_put, raw_put, obj=cm_doc))
        else:
            st_post, raw_post = self.api_request(
                "POST",
                cm_collection_path,
                body=json.dumps(cm_doc).encode("utf-8"),
                content_type="application/json",
            )
            if st_post == 409:
                # Concurrent create race: refetch resourceVersion and PUT.
                st_get2, raw_get2 = self.api_request("GET", cm_path)
                if st_get2 == 200 and raw_get2:
                    try:
                        rv = (json.loads(raw_get2.decode("utf-8")).get("metadata") or {}).get("resourceVersion")
                        if rv:
                            cm_doc["metadata"]["resourceVersion"] = rv
                    except Exception:
                        pass
                st_put2, raw_put2 = self.api_request(
                    "PUT",
                    cm_path,
                    body=json.dumps(cm_doc).encode("utf-8"),
                    content_type="application/json",
                )
                if not (200 <= st_put2 < 300):
                    raise RuntimeError(self._format_k8s_api_error("PUT", cm_path, st_put2, raw_put2, obj=cm_doc))
            elif not (200 <= st_post < 300):
                raise RuntimeError(
                    self._format_k8s_api_error("POST", cm_collection_path, st_post, raw_post, obj=cm_doc)
                )

    def ensure_pki(
        self,
        prefer_cluster: bool = True,
        *,
        allow_adhoc_fallback: bool = True,
    ) -> Path:
        """Obtain PKI from Secret/kwok-pki in the cluster if present, or generate ad-hoc."""
        if self._tmp_pki_dir is None or not self._tmp_pki_dir.exists():
            self._tmp_pki_dir = Path(tempfile.mkdtemp(prefix="kueue-optimizer-pki-"))
            self._ssl_ctx = None
        extra_sans = collect_extension_pki_sans(self.extensions, self.chamber_namespace)
        _, source = ensure_pki_dir(
            chamber_namespace=self.chamber_namespace,
            target_pki_dir=self._tmp_pki_dir,
            prefer_cluster=prefer_cluster,
            allow_adhoc_fallback=allow_adhoc_fallback,
            extra_sans=extra_sans,
        )
        if self._pki_source is None:
            self._pki_source = source
        return self._tmp_pki_dir

    def close(self) -> None:
        atexit.unregister(self.close)
        if self._executor is not None:
            try:
                self._executor.shutdown(wait=False, cancel_futures=True)
            except Exception:
                pass
            self._executor = None
        self._close_https_conns()
        for proc in (self._apiserver_pf_proc, self._prom_pf_proc, self._registry_pf_proc):
            self._terminate_and_reap_proc(proc, wait_timeout=3.0)
        self._apiserver_pf_proc = None
        self._prom_pf_proc = None
        self._prom_pf_port = None
        self._registry_pf_proc = None
        self._registry_pf_port = None
        for tmp_d in (self._tmp_deploy_dir, self._tmp_pki_dir):
            if tmp_d and tmp_d.exists():
                shutil.rmtree(tmp_d, ignore_errors=True)
        self._tmp_deploy_dir = None
        self._tmp_pki_dir = None
        self._ssl_ctx = None

    def prepare_tmp_deploy_dir(
        self,
        initial_nodes: list[dict[str, Any]] | None = None,
        include_overlays: bool = False,
        prefer_cluster_pki: bool = True,
        check_cluster_ports: bool = False,
    ) -> Path:
        if check_cluster_ports:
            self._resolve_cluster_registry_port(check_cluster=True)

        if self._tmp_deploy_dir is None or not self._tmp_deploy_dir.exists():
            self._tmp_deploy_dir = Path(tempfile.mkdtemp(prefix="kueue-optimizer-chamber-deploy-"))
        base_dst = self._tmp_deploy_dir / "base"
        if base_dst.exists():
            shutil.rmtree(base_dst)
        shutil.copytree(DEPLOY_DIR / "base", base_dst)

        # Populate PKI (from cluster Secret/kwok-pki if running, or generated ad-hoc) and inject caBundle
        pki_src = self.ensure_pki(prefer_cluster=prefer_cluster_pki)
        pki_dst = base_dst / "pki"
        if pki_dst.exists():
            shutil.rmtree(pki_dst)
        shutil.copytree(pki_src, pki_dst)
        inject_ca_bundle_into_manifests(base_dst / "manifests", (pki_dst / "ca.crt").read_bytes())

        # Keep bootstrap kwok-nodes.yaml minimal when node count is large so ConfigMap/kwok-bootstrap
        # stays well under the 1MiB ConfigMap limit; nodes are synced via sync_kwok_nodes().
        nodes_file = base_dst / "manifests" / "kwok-nodes.yaml"
        if initial_nodes is not None:
            if len(initial_nodes) <= 50 and len(initial_nodes) > 0:
                nodes_file.write_text(docs_to_pretty_yaml(initial_nodes), encoding="utf-8")
            else:
                nodes_file.write_text("# Managed by ChamberManager\n", encoding="utf-8")

        patch_prometheus_scrape_interval(base_dst / "config" / "prometheus.yaml", self.scrape_interval)
        patch_namespace_manifest(base_dst / "namespace.yaml", self.chamber_namespace)
        patch_kustomization_namespace(base_dst / "kustomization.yaml", self.chamber_namespace)

        eff_wfpr, eff_fg = reconcile_wait_for_pods_ready_feature_gates(
            self.wait_for_pods_ready,
            self.kueue_feature_gates,
        )
        allow_unknown_fg = bool(self.kueue_image and not self.kueue_build_dir)
        self._patch_registry_manifest(base_dst, self.registry_port, self.registry_memory_limit)
        rendered_cfg, sanitized_fg = render_kueue_controller_config(
            base_dst,
            enable_fair_sharing=self.enable_fair_sharing,
            fair_sharing_strategies=self.fair_sharing_strategies,
            afs_cfg=self.admission_fair_sharing,
            wfpr_cfg=eff_wfpr,
            mk_cfg=self.multi_kueue_config,
            feature_gates=eff_fg,
            kueue_build_dir=self.kueue_build_dir,
            allow_unknown_feature_gates=allow_unknown_fg,
            emit_feature_gate_warnings=True,
            resources_block=self.kueue_resources_config,
            manage_jobs_without_queue_name=self.manage_jobs_without_queue_name,
            integrations_frameworks=self.kueue_integrations_frameworks,
        )
        self._effective_wfpr_config = eff_wfpr
        self._effective_feature_gates = sanitized_fg
        if rendered_cfg is not None:
            self._rendered_controller_manager_config_yaml = rendered_cfg

        active_kueue_img = self._resolved_kueue_image or self.kueue_image
        if active_kueue_img:
            self._patch_kustomize_kueue_image(base_dst, active_kueue_img)

        self._patch_chamber_resource_profile(base_dst, self.resource_profile)

        if self.extensions:
            ext_resource_files: list[str] = []
            ext_crd_cms: list[tuple[str, str]] = []
            ca_pem = (pki_dst / "ca.crt").read_bytes()
            for ext in self.extensions:
                rendered_docs = render_extension_host_manifests(
                    ext,
                    resolved_images=self._resolved_extension_images,
                )
                ext_rel = f"ext-{ext.name}.yaml"
                if rendered_docs:
                    (base_dst / ext_rel).write_text(docs_to_pretty_yaml(rendered_docs), encoding="utf-8")
                    ext_resource_files.append(ext_rel)
                if ext.crd_docs:
                    crd_rel = f"manifests/ext-{ext.name}-crds.yaml"
                    crd_path = base_dst / crd_rel
                    crd_path.parent.mkdir(parents=True, exist_ok=True)
                    crd_path.write_text(docs_to_pretty_yaml(list(ext.crd_docs)), encoding="utf-8")
                    ext_crd_cms.append((f"ext-{ext.name}-crds", crd_rel))
                if ext.bootstrap_manifest_docs:
                    boot_rel = f"manifests/ext-{ext.name}-bootstrap.yaml"
                    boot_path = base_dst / boot_rel
                    boot_path.parent.mkdir(parents=True, exist_ok=True)
                    boot_path.write_text(
                        render_extension_bootstrap_yaml(ext.bootstrap_manifest_docs, ca_pem),
                        encoding="utf-8",
                    )
                    ext_crd_cms.append((f"ext-{ext.name}-bootstrap", boot_rel))
            patch_kustomization_extensions(
                base_dst / "kustomization.yaml",
                ext_resource_files,
                ext_crd_cms,
            )
            patch_prometheus_extension_scrapes(base_dst / "config" / "prometheus.yaml", self.extensions)

        if include_overlays:
            overlays_dst = self._tmp_deploy_dir / "overlays"
            if overlays_dst.exists():
                shutil.rmtree(overlays_dst)
            shutil.copytree(DEPLOY_DIR / "overlays", overlays_dst)
            ov_kust = overlays_dst / "with-sample-queues" / "kustomization.yaml"
            if ov_kust.exists():
                patch_kustomization_namespace(ov_kust, self.chamber_namespace)
            root_kust = self._tmp_deploy_dir / "kustomization.yaml"
            shutil.copy2(DEPLOY_DIR / "kustomization.yaml", root_kust)
            patch_kustomization_namespace(root_kust, self.chamber_namespace)
        return base_dst

    def _is_host_deployment_ready(self, dep_name: str) -> bool:
        try:
            dep_proc = self.host_kubectl(
                ["-n", self.chamber_namespace, "get", "deployment", dep_name, "-o", "json"],
                check=False,
                timeout=20.0,
            )
        except subprocess.TimeoutExpired:
            return False
        if dep_proc is None or dep_proc.returncode != 0 or not dep_proc.stdout:
            return False
        try:
            dep_obj = json.loads(dep_proc.stdout)
        except json.JSONDecodeError:
            return False
        return _is_deployment_ready(dep_obj)

    def _wait_rollout_status(
        self,
        dep: str,
        *,
        timeout_sec: float = 30.0,
        kubectl_timeout_padding: float = 15.0,
    ) -> None:
        self.host_kubectl(
            [
                "-n",
                self.chamber_namespace,
                "rollout",
                "status",
                f"--timeout={int(timeout_sec)}s",
                dep,
            ],
            timeout=timeout_sec + kubectl_timeout_padding,
            stream_output=True,
        )

    def _wait_for_kueue_rollout_with_fg_recovery(
        self,
        base_dst: Path,
        active_fg: dict[str, bool],
        *,
        cancel_event: threading.Event | None = None,
    ) -> None:
        """Wait for deployment/kueue-controller-manager, auto-stripping any gate rejected by a newer Kueue image."""
        fg_state = dict(active_fg)
        deadline = time.monotonic() + 300.0
        while time.monotonic() < deadline:
            if cancel_event is not None and cancel_event.is_set():
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled during Kueue rollout wait."
                )
            if self._is_host_deployment_ready("kueue-controller-manager"):
                return

            if cancel_event is not None and cancel_event.is_set():
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled during Kueue rollout wait."
                )

            if fg_state:
                try:
                    pods_proc = self.host_kubectl(
                        [
                            "-n",
                            self.chamber_namespace,
                            "get",
                            "pods",
                            "-l",
                            "app.kubernetes.io/component=kueue-controller-manager",
                            "-o",
                            "json",
                        ],
                        check=False,
                        timeout=20.0,
                    )
                except subprocess.TimeoutExpired:
                    pods_proc = None
                rejected_gates: set[str] = set()
                if pods_proc is not None and pods_proc.returncode == 0 and pods_proc.stdout:
                    try:
                        pod_items = json.loads(pods_proc.stdout).get("items") or []
                    except json.JSONDecodeError:
                        pod_items = []
                    for p_it in pod_items:
                        p_name = str(((p_it.get("metadata") or {}).get("name")) or "")
                        if not p_name or (p_it.get("metadata") or {}).get("deletionTimestamp"):
                            continue
                        c_statuses = ((p_it.get("status") or {}).get("containerStatuses")) or []
                        crashed = False
                        use_prev = False
                        for cs in c_statuses:
                            st_c = cs.get("state") or {}
                            last_c = cs.get("lastState") or {}
                            term_cur = st_c.get("terminated") or {}
                            term_prev = last_c.get("terminated") or {}
                            wait_cur = st_c.get("waiting") or {}
                            if term_cur and int(term_cur.get("exitCode") or 0) != 0:
                                crashed = True
                            elif wait_cur.get("reason") in ("CrashLoopBackOff", "Error") and term_prev:
                                crashed = True
                                use_prev = True
                        if not crashed:
                            continue
                        log_args = ["-n", self.chamber_namespace, "logs", p_name, "-c", "manager", "--tail=80"]
                        if use_prev:
                            log_args.append("--previous")
                        try:
                            log_proc = self.host_kubectl(log_args, check=False, timeout=15.0)
                        except subprocess.TimeoutExpired:
                            continue
                        log_txt = f"{log_proc.stdout or ''}\n{log_proc.stderr or ''}"
                        for m_unrec in re.finditer(r"unrecognized feature gate:\s*([A-Za-z0-9_]+)", log_txt):
                            if m_unrec.group(1) in fg_state:
                                rejected_gates.add(m_unrec.group(1))
                        for m_lock in re.finditer(r"cannot set feature gate\s+([A-Za-z0-9_]+)", log_txt):
                            if m_lock.group(1) in fg_state:
                                rejected_gates.add(m_lock.group(1))
                if rejected_gates:
                    dropped_list = ", ".join(sorted(rejected_gates))
                    print(
                        f"WARN: Chamber Kueue image rejected featureGate(s) [{dropped_list}]; "
                        "stripping from kueue-manager-config and restarting kueue-controller-manager...",
                        flush=True,
                    )
                    for rg in rejected_gates:
                        fg_state.pop(rg, None)
                    self._patch_kueue_feature_gates_config(
                        base_dst,
                        fg_state,
                        kueue_build_dir=self.kueue_build_dir,
                        allow_unknown=bool(self.kueue_image and not self.kueue_build_dir),
                        emit_warnings=False,
                    )
                    cfg_file = base_dst / "config" / "controller_manager_config.yaml"
                    if cfg_file.is_file():
                        updated_cfg = cfg_file.read_text(encoding="utf-8")
                        self._rendered_controller_manager_config_yaml = updated_cfg
                        cm_patch = json.dumps({"data": {"controller_manager_config.yaml": updated_cfg}})
                        self.host_kubectl(
                            [
                                "-n",
                                self.chamber_namespace,
                                "patch",
                                "configmap",
                                "kueue-manager-config",
                                "--type=merge",
                                "-p",
                                cm_patch,
                            ],
                            stream_output=True,
                        )
                    else:
                        self.host_kubectl(
                            ["apply", "--server-side", "--force-conflicts", "-k", str(base_dst)],
                            stream_output=True,
                        )
                    self.host_kubectl(
                        ["-n", self.chamber_namespace, "rollout", "restart", "deployment/kueue-controller-manager"],
                        stream_output=True,
                    )
            if cancel_event is not None:
                if cancel_event.wait(2.0):
                    raise ChamberDeployCancelledError(
                        f"Chamber deployment in '{self.chamber_namespace}' cancelled during Kueue rollout wait."
                    )
            else:
                time.sleep(2.0)

        if cancel_event is not None and cancel_event.is_set():
            raise ChamberDeployCancelledError(
                f"Chamber deployment in '{self.chamber_namespace}' cancelled during Kueue rollout wait."
            )

        # Final standard rollout check to surface kubectl's exact status error on timeout.
        self._wait_rollout_status("deployment/kueue-controller-manager", timeout_sec=30.0)

    def _wait_for_deployment_rollout_cancellable(
        self,
        dep: str,
        *,
        cancel_event: threading.Event,
        timeout_sec: float = 300.0,
    ) -> None:
        dep_name = dep.split("/", 1)[1] if "/" in dep else dep
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            if cancel_event.is_set():
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled while waiting for {dep}."
                )
            if self._is_host_deployment_ready(dep_name):
                return
            if cancel_event.is_set() or cancel_event.wait(2.0):
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled while waiting for {dep}."
                )
        if cancel_event.is_set():
            raise ChamberDeployCancelledError(
                f"Chamber deployment in '{self.chamber_namespace}' cancelled while waiting for {dep}."
            )
        self._wait_rollout_status(dep, timeout_sec=30.0)

    def deploy_chamber(
        self,
        initial_nodes: list[dict[str, Any]] | None = None,
        *,
        cancel_event: threading.Event | None = None,
    ) -> None:
        def _check_cancelled() -> None:
            if cancel_event is not None and cancel_event.is_set():
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled."
                )

        _check_cancelled()
        self._ensure_namespace_safe_for_apply(record_creation=False)
        _check_cancelled()
        self._resolve_cluster_registry_port(check_cluster=not self._registry_port_resolved)
        _check_cancelled()
        self._prepare_adhoc_kueue_image_before_deploy()
        _check_cancelled()
        self._resolved_extension_images = self._prepare_extension_images_before_deploy()
        _check_cancelled()
        base_dst = self.prepare_tmp_deploy_dir(initial_nodes=initial_nodes, check_cluster_ports=False)
        _check_cancelled()
        pki_note = "cluster Secret/kwok-pki" if self._pki_source == "cluster" else "ad-hoc generated PKI"
        kueue_img_note = self._resolved_kueue_image or DEFAULT_KUEUE_IMAGE
        fs_note = (
            f"enabled [{', '.join(self.fair_sharing_strategies)}]"
            if self.enable_fair_sharing
            else "disabled"
        )
        afs_note = (
            f", AdmissionFairSharing: [{self.admission_fair_sharing.summary_str()}]"
            if self.admission_fair_sharing and self.admission_fair_sharing.enabled
            else ""
        )
        eff_wfpr_log = self._effective_wfpr_config
        eff_fg_log = self._effective_feature_gates
        wfpr_note = (
            f", WaitForPodsReady: [{eff_wfpr_log.summary_str()}]"
            if eff_wfpr_log and (not eff_wfpr_log.enabled or eff_wfpr_log.configured)
            else ""
        )
        mk_note = (
            f", MultiKueue: [{self.multi_kueue_config.summary_str()}]"
            if self.multi_kueue_config and self.multi_kueue_config.configured
            else ""
        )
        fg_note = (
            f", FeatureGates: {eff_fg_log}"
            if eff_fg_log
            else ""
        )
        rp_note = (
            f", ResourceProfile: {self.resource_profile}"
            if self.resource_profile != DEFAULT_RESOURCE_PROFILE
            else ""
        )
        ext_note = (
            f", Extensions: [{', '.join(ext.name for ext in self.extensions)}]"
            if self.extensions
            else ""
        )
        print(
            f"==> Preparing & deploying chamber into host cluster namespace '{self.chamber_namespace}' "
            f"(PKI: {pki_note}, Registry: localhost:{self.registry_port} [RAM {self.registry_memory_limit}], "
            f"Kueue: {kueue_img_note}, FairSharing: {fs_note}{afs_note}{wfpr_note}{mk_note}{fg_note}{rp_note}"
            f"{ext_note}, Prometheus scrape: {self.scrape_interval})...",
            flush=True,
        )
        _check_cancelled()
        self._ensure_namespace_safe_for_apply(record_creation=True)
        self.host_kubectl(
            ["apply", "--server-side", "--force-conflicts", "-k", str(base_dst)],
            stream_output=True,
        )
        _check_cancelled()

        print(
            f"==> Waiting for chamber control-plane Deployments in '{self.chamber_namespace}' to become Available...",
            flush=True,
        )

        local_cancel = threading.Event()
        eff_cancel: Any = (
            _CompositeCancelEvent(cancel_event, local_cancel)
            if cancel_event is not None
            else local_cancel
        )

        def _wait_one_deployment(dep: str) -> None:
            if eff_cancel.is_set():
                raise ChamberDeployCancelledError(
                    f"Chamber deployment in '{self.chamber_namespace}' cancelled."
                )
            if dep == "deployment/kueue-controller-manager" and eff_fg_log:
                self._wait_for_kueue_rollout_with_fg_recovery(base_dst, eff_fg_log, cancel_event=eff_cancel)
                return
            self._wait_for_deployment_rollout_cancellable(dep, cancel_event=eff_cancel, timeout_sec=300.0)

        target_deployments = list(CHAMBER_DEPLOYMENTS) + [
            f"deployment/{dep_name}" for dep_name in self.extension_deployment_names
        ]
        with ThreadPoolExecutor(max_workers=len(target_deployments)) as pool:
            futs = [pool.submit(_wait_one_deployment, dep) for dep in target_deployments]
            try:
                for fut in as_completed(futs):
                    fut.result()
            except BaseException:
                local_cancel.set()
                raise

    def verify_extension_deployments_present(self) -> None:
        """Verify all expected extension Deployments exist and are ready when reusing a chamber."""
        if not self.extensions:
            return
        missing: list[str] = []
        not_ready: list[str] = []
        for dep_name in self.extension_deployment_names:
            proc = self.host_kubectl(
                ["-n", self.chamber_namespace, "get", "deployment", dep_name, "-o", "json"],
                check=False,
                timeout=20.0,
            )
            if proc.returncode != 0 or not proc.stdout:
                missing.append(dep_name)
                continue
            try:
                dep_obj = json.loads(proc.stdout)
            except json.JSONDecodeError:
                not_ready.append(dep_name)
                continue
            if not _is_deployment_ready(dep_obj):
                not_ready.append(dep_name)
        if missing or not_ready:
            parts: list[str] = []
            if missing:
                parts.append(f"missing: {', '.join(missing)}")
            if not_ready:
                parts.append(f"unready: {', '.join(not_ready)}")
            raise RuntimeError(
                f"Reused chamber '{self.chamber_namespace}' is missing or has unready extension "
                f"Deployment(s) ({'; '.join(parts)}). Re-run without --skip-chamber-deploy so "
                "extensions are deployed into the chamber."
            )

    def apply_extension_virtual_resources(self, timeout_sec: float = 90.0) -> None:
        """Install extension CRDs and virtual manifests into kwok-kube-apiserver and wait for AdmissionChecks."""
        if not self.extensions:
            return
        self.ensure_kwok_connection()

        all_crd_docs: list[dict[str, Any]] = []
        all_crd_names: list[str] = []
        all_manifest_docs: list[dict[str, Any]] = []
        all_ac_names: list[str] = []
        for ext in self.extensions:
            all_crd_docs.extend(ext.crd_docs)
            all_crd_names.extend(ext.crd_names)
            all_manifest_docs.extend(ext.manifest_docs)
            for ac_name in ext.admission_check_names:
                if ac_name not in all_ac_names:
                    all_ac_names.append(ac_name)

        if all_crd_docs:
            print(
                f"==> Ensuring {len(all_crd_names)} extension CRD(s) on virtual kwok-kube-apiserver...",
                flush=True,
            )
            self.kwok_kubectl(
                ["apply", "--server-side", "--force-conflicts", "-f", "-"],
                input_text=docs_to_pretty_yaml(all_crd_docs),
            )
            self.wait_for_crds(required_crds=tuple(all_crd_names), timeout_sec=timeout_sec)

        if all_manifest_docs:
            pki_dir = self.ensure_pki(prefer_cluster=True)
            ca_pem = (pki_dir / "ca.crt").read_bytes()
            patched_docs = order_namespaces_first(substitute_ca_bundle_in_docs(all_manifest_docs, ca_pem))
            print(
                f"==> Applying {len(patched_docs)} extension virtual manifest(s) to kwok-kube-apiserver...",
                flush=True,
            )
            self.kwok_kubectl(
                ["apply", "--server-side", "--force-conflicts", "-f", "-"],
                input_text=docs_to_pretty_yaml(patched_docs),
            )

        if not all_ac_names:
            return

        print(
            f"==> Waiting for extension AdmissionCheck(s) to become Active: {', '.join(all_ac_names)}...",
            flush=True,
        )
        req_ac = set(all_ac_names)
        last_ac_map: dict[str, dict[str, Any]] = {}
        wait_start = time.monotonic()
        deadline = wait_start + timeout_sec
        while time.monotonic() < deadline:
            st, raw = self.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/admissionchecks")
            if st == 200 and raw:
                items = json.loads(raw.decode("utf-8")).get("items") or []
                last_ac_map = {str((it.get("metadata") or {}).get("name") or ""): it for it in items}
                active = {
                    name
                    for name, it in last_ac_map.items()
                    if any(
                        c.get("type") == "Active" and c.get("status") == "True"
                        for c in (it.get("status") or {}).get("conditions") or []
                    )
                }
                if req_ac.issubset(active):
                    return
            waited = time.monotonic() - wait_start
            time.sleep(0.1 if waited < 2.0 else (0.25 if waited < 5.0 else 0.5))

        diag_parts: list[str] = []
        for ac_name in sorted(req_ac):
            obj = last_ac_map.get(ac_name)
            if obj is None:
                diag_parts.append(f"AdmissionCheck/{ac_name}: missing")
                continue
            cond = next(
                (
                    c
                    for c in ((obj.get("status") or {}).get("conditions") or [])
                    if isinstance(c, dict) and c.get("type") == "Active"
                ),
                None,
            )
            if cond is None:
                diag_parts.append(f"AdmissionCheck/{ac_name}: Active condition not yet reported")
            else:
                diag_parts.append(
                    f"AdmissionCheck/{ac_name}: status={cond.get('status')}, "
                    f"reason={cond.get('reason', '')}, message={cond.get('message', '')}"
                )
        raise RuntimeError(
            "Timed out waiting for extension AdmissionCheck(s) to become Active: "
            + "; ".join(diag_parts)
        )

    def write_local_kubeconfig(
        self,
        prefer_cluster: bool = True,
        *,
        allow_adhoc_fallback: bool = True,
    ) -> Path:
        pki_dir = self.ensure_pki(
            prefer_cluster=prefer_cluster,
            allow_adhoc_fallback=allow_adhoc_fallback,
        )
        raw_kc = (pki_dir / "kubeconfig").read_text(encoding="utf-8")
        kc_text = raw_kc.replace(
            "https://kwok-kube-apiserver:6443",
            f"https://127.0.0.1:{self.apiserver_port}",
        )
        _write_file_mode(self.kubeconfig_path, kc_text.encode("utf-8"), 0o600)
        return self.kubeconfig_path

    def ensure_kwok_connection(self, *, allow_adhoc_fallback: bool = True) -> None:
        self.write_local_kubeconfig(
            prefer_cluster=True,
            allow_adhoc_fallback=allow_adhoc_fallback,
        )
        with self._pf_lock:
            self._start_or_restart_apiserver_pf_locked(timeout_sec=60.0)

    @staticmethod
    def _is_local_tcp_port_listening(port: int) -> bool:
        """Return True if a process is actively accepting TCP connections on 127.0.0.1:<port>."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.25)
            return sock.connect_ex(("127.0.0.1", int(port))) == 0

    def _probe_prometheus_ready(self, port: int, timeout: float = 1.5) -> bool:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        url = f"http://127.0.0.1:{port}/-/ready"
        try:
            with opener.open(url, timeout=timeout) as resp:
                resp.read()
                status = getattr(resp, "status", 200)
                return isinstance(status, int) and 200 <= status < 300
        except Exception:
            return False

    def ensure_prometheus_connection(self, timeout_sec: float = 15.0) -> None:
        with self._pf_lock:
            # Never reuse an unverified localhost listener owned by another chamber/process.
            if (
                self._prom_pf_proc is not None
                and self._prom_pf_proc.poll() is None
                and self._prom_pf_port == self.prometheus_port
            ):
                if self._probe_prometheus_ready(self.prometheus_port, timeout=1.5):
                    return
                self._terminate_and_reap_proc(self._prom_pf_proc)
                self._prom_pf_proc = None
                self._prom_pf_port = None
            elif self._prom_pf_proc is not None:
                self._terminate_and_reap_proc(self._prom_pf_proc)
                self._prom_pf_proc = None
                self._prom_pf_port = None

            killed_stale = self._pkill_chamber_port_forward("prometheus", f"{self.prometheus_port}:9090")
            if killed_stale is True:
                clear_deadline = time.monotonic() + 2.0
                while time.monotonic() < clear_deadline and self._is_local_tcp_port_listening(
                    self.prometheus_port
                ):
                    time.sleep(0.05)

            port_occupied = (
                not _wait_localhost_port_free(
                    self.prometheus_port,
                    wait_sec=1.5 if killed_stale is True else 0.0,
                )
                or self._is_local_tcp_port_listening(self.prometheus_port)
                or self._probe_prometheus_ready(self.prometheus_port, timeout=0.5)
            )
            prev_port = self.prometheus_port
            use_ephemeral_port = False
            if port_occupied:
                if self._explicit_prometheus_port is not None:
                    raise RuntimeError(
                        f"Requested local Prometheus port 127.0.0.1:{self.prometheus_port} is already in use by "
                        f"another process/chamber (not owned by chamber '{self.chamber_namespace}'). Choose an "
                        "unused --prometheus-port to preserve per-chamber metrics isolation."
                    )
                use_ephemeral_port = True
                print(
                    f"    Note: Local Prometheus port {prev_port} is in use by another process; "
                    f"requesting an OS-assigned local port from kubectl for chamber '{self.chamber_namespace}'.",
                    flush=True,
                )

            max_attempts = 1 if self._explicit_prometheus_port is not None else 3
            effective_timeout = max(1.0, float(timeout_sec))
            max_probes = max(1, int(math.ceil(effective_timeout)))
            last_stderr = ""
            last_target_port = 0 if use_ephemeral_port else self.prometheus_port
            for attempt in range(max_attempts):
                requested_port = 0 if (use_ephemeral_port or attempt > 0) else self.prometheus_port
                last_target_port = requested_port
                proc, bound_port, attempt_stderr = self._spawn_and_probe_port_forward(
                    service="prometheus",
                    requested_port=requested_port,
                    target_port=9090,
                    probe_fn=lambda p: self._probe_prometheus_ready(p, timeout=1.5),
                    probe_attempts=max_probes,
                    probe_step_sec=1.0,
                    probe_deadline=time.monotonic() + effective_timeout,
                    bind_timeout_sec=min(10.0, effective_timeout),
                    popen_fn=subprocess.Popen,
                    sleep_fn=time.sleep,
                    monotonic_fn=time.monotonic,
                )
                if proc is not None and bound_port is not None:
                    self._prom_pf_proc = proc
                    self.prometheus_port = bound_port
                    self._prom_pf_port = bound_port
                    if bound_port != prev_port:
                        print(
                            f"    Note: Bound chamber '{self.chamber_namespace}' Prometheus "
                            f"port-forward on localhost:{bound_port}.",
                            flush=True,
                        )
                    return

                self._prom_pf_proc = None
                self._prom_pf_port = None
                if attempt_stderr:
                    last_stderr = attempt_stderr
                if attempt + 1 < max_attempts:
                    port_label = f"localhost:{requested_port}" if requested_port else "an OS-assigned local port"
                    err_hint = f" ({attempt_stderr.splitlines()[-1]})" if attempt_stderr else ""
                    print(
                        f"    Note: Prometheus port-forward on {port_label} failed to become ready{err_hint}; "
                        f"retrying on an OS-assigned local port for chamber '{self.chamber_namespace}' "
                        f"(attempt {attempt + 2}/{max_attempts}).",
                        flush=True,
                    )

            port_desc = f"localhost:{last_target_port}" if last_target_port else "an OS-assigned local port"
            err_detail = f": {last_stderr}" if last_stderr else ""
            raise RuntimeError(
                f"Timed out waiting to connect to Prometheus svc/prometheus in namespace "
                f"'{self.chamber_namespace}' on {port_desc} after {max_attempts} attempt(s){err_detail}"
            )

    def wait_for_prometheus_scrape(self, target_epoch: float) -> int:
        """Wait for at least one Prometheus scrape of kueue-metrics at or after target_epoch."""
        self.ensure_prometheus_connection()
        try:
            parsed_interval = parse_duration_seconds(self.scrape_interval)
        except ValueError:
            parsed_interval = None
        interval_sec = parsed_interval if (parsed_interval is not None and parsed_interval > 0.0) else 10.0
        max_wait = max(3.0, interval_sec + 5.0)
        poll_step = min(1.0, max(0.1, interval_sec))
        path = "/api/v1/query?query=timestamp(up%7Bjob%3D%22kueue-metrics%22%7D)"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def _get_last_scrape_ts() -> float:
            try:
                with opener.open(f"http://127.0.0.1:{self.prometheus_port}{path}", timeout=3.0) as r:
                    data = json.loads(r.read().decode("utf-8"))
            except Exception:
                raw = f"/api/v1/namespaces/{self.chamber_namespace}/services/http:prometheus:9090/proxy{path}"
                proc = self.host_kubectl(["get", "--raw", raw], check=False, timeout=10.0)
                if proc.returncode != 0 or not proc.stdout:
                    return 0.0
                try:
                    data = json.loads(proc.stdout)
                except (ValueError, TypeError):
                    return 0.0
            res = (data.get("data") or {}).get("result") or [] if isinstance(data, dict) else []
            if res:
                return float(res[0]["value"][1])
            return 0.0

        deadline = time.time() + max_wait
        last_ts = 0.0
        while True:
            if time.time() >= deadline:
                break
            last_ts = _get_last_scrape_ts()
            if last_ts >= target_epoch:
                break
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            time.sleep(min(poll_step, remaining))
        return int(max(target_epoch, last_ts, time.time()))

    def run_kueue_metrics_report(
        self,
        queueing_strategy: str,
        start_epoch: float,
        end_epoch: float,
        jobset_count: int,
        total_pods: int,
        wait_for_scrape: bool = True,
    ) -> None:
        """Capture test-end cluster state, wait for final Prometheus scrape, and run kueue_metrics_report.py."""
        # Snapshot cluster state IMMEDIATELY at end_epoch before waiting for the final Prometheus scrape
        # so workloads actively running at test end are captured without post-test drift.
        snap_path: Path | None = None
        snap_data = self.capture_cluster_saturation_snapshot(eval_epoch=end_epoch)
        if snap_data is not None:
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    prefix="kueue-optimizer-sat-snap-",
                    suffix=".json",
                    delete=False,
                ) as tf:
                    json.dump(snap_data, tf)
                    snap_path = Path(tf.name)
            except Exception:
                snap_path = None

        try:
            self.ensure_prometheus_connection()
            if wait_for_scrape:
                print("==> Waiting for final Prometheus scrape of Kueue metrics...", flush=True)
                query_end_epoch = self.wait_for_prometheus_scrape(end_epoch)
            else:
                query_end_epoch = int(max(start_epoch + 1, end_epoch))

            cmd = [
                sys.executable,
                str(SCRIPT_DIR / "kueue_metrics_report.py"),
                "--namespace",
                self.chamber_namespace,
                "--workload-namespace",
                self.workload_namespace,
                "--queueing-strategy",
                queueing_strategy,
                "--prometheus-url",
                f"http://127.0.0.1:{self.prometheus_port}",
                "--start-epoch",
                f"{start_epoch:.3f}",
                "--end-epoch",
                f"{max(start_epoch, end_epoch):.3f}",
                "--query-end-epoch",
                str(int(query_end_epoch)),
                "--jobset-count",
                str(jobset_count),
                "--total-pods",
                str(total_pods),
            ]
            if snap_path is not None:
                cmd.extend(["--cluster-snapshot-json", str(snap_path)])
            if self.kubeconfig_path.is_file():
                cmd.extend(["--kubeconfig", str(self.kubeconfig_path)])

            proc = subprocess.run(cmd, check=False)
            if proc.returncode != 0:
                raise RuntimeError(
                    f"kueue_metrics_report.py failed with exit code {proc.returncode} "
                    f"for chamber '{self.chamber_namespace}'."
                )
        finally:
            if snap_path is not None:
                try:
                    snap_path.unlink(missing_ok=True)
                except Exception:
                    pass

    def check_chamber_health_snapshot(
        self,
        *,
        components: dict[str, str] | None = None,
    ) -> ChamberHealthSnapshot:
        """Query host-cluster Pods in this chamber namespace and summarize readiness and restarts."""
        target_components = dict(self.health_components if components is None else components)
        try:
            proc = self.host_kubectl(
                ["-n", self.chamber_namespace, "get", "pods", "-o", "json"],
                check=False,
                timeout=15.0,
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            return ChamberHealthSnapshot(query_ok=False, error=str(exc)[:300])
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:300]
            return ChamberHealthSnapshot(query_ok=False, error=err_msg)
        try:
            payload = json.loads(proc.stdout or "{}")
            pod_items = payload.get("items") or []
        except (json.JSONDecodeError, AttributeError) as exc:
            return ChamberHealthSnapshot(query_ok=False, error=f"invalid pods JSON: {exc}")

        counts: dict[str, dict[str, Any]] = {
            dep_name: {"ready": 0, "total": 0, "restarts": 0, "uids": []}
            for dep_name in target_components.values()
        }
        dep_names_by_len = tuple(sorted(set(target_components.values()), key=len, reverse=True))
        monitored_deps = frozenset(dep_names_by_len)
        for pod in pod_items:
            if not isinstance(pod, dict):
                continue
            meta = pod.get("metadata") or {}
            if meta.get("deletionTimestamp"):
                continue
            st_obj = pod.get("status") or {}
            phase = str(st_obj.get("phase") or "")
            # Ignore terminal Failed/Succeeded Pods (for example, old kubelet-Evicted Pods left behind
            # from earlier runs when reusing a chamber via --skip-chamber-deploy).
            if phase in ("Failed", "Succeeded"):
                continue
            labels = meta.get("labels") or {}
            ext_dep_label = str(labels.get("kueue-optimizer.gke.io/deployment") or "")
            comp_label = str(labels.get("app.kubernetes.io/component") or "")
            pod_name = str(meta.get("name") or "")
            dep_name = ext_dep_label if ext_dep_label in monitored_deps else None
            if dep_name is None:
                dep_name = target_components.get(comp_label)
            if dep_name is None:
                for cand_dep in dep_names_by_len:
                    if pod_name.startswith(f"{cand_dep}-"):
                        dep_name = cand_dep
                        break
            if dep_name is None:
                continue

            entry = counts[dep_name]
            entry["total"] += 1
            pod_uid = str(meta.get("uid") or pod_name)
            if pod_uid:
                entry["uids"].append(pod_uid)

            conds = st_obj.get("conditions") or []
            is_ready = phase == "Running" and any(
                isinstance(c, dict) and c.get("type") == "Ready" and c.get("status") == "True"
                for c in conds
            )
            if is_ready:
                entry["ready"] += 1

            for cs_key in ("containerStatuses", "initContainerStatuses"):
                for cs in st_obj.get(cs_key) or []:
                    if isinstance(cs, dict):
                        try:
                            entry["restarts"] += max(0, int(cs.get("restartCount") or 0))
                        except (TypeError, ValueError):
                            pass

        comp_statuses = {
            dep_name: ComponentHealthStatus(
                deployment=dep_name,
                ready_pods=int(info["ready"]),
                total_pods=int(info["total"]),
                restart_count=int(info["restarts"]),
                pod_uids=tuple(sorted(info["uids"])),
            )
            for dep_name, info in counts.items()
        }
        return ChamberHealthSnapshot(components=comp_statuses, query_ok=True)

    def cleanup_chamber(self, *, print_lock: threading.Lock | None = None) -> None:
        def _say(msg: str) -> None:
            if print_lock is not None:
                with print_lock:
                    print(msg, flush=True)
            else:
                print(msg, flush=True)

        def _remove_kubeconfig() -> None:
            try:
                self.kubeconfig_path.unlink()
                _say(f"    Removed {self.kubeconfig_path}")
            except FileNotFoundError:
                pass

        _say(f"==> Cleaning up chamber in host cluster namespace '{self.chamber_namespace}'...")
        self.close()
        for svc in ("kwok-kube-apiserver", "prometheus", "kwok-registry"):
            self._pkill_chamber_port_forward(svc)

        ns_obj = self._inspect_chamber_namespace(
            action="before cleanup",
            refuse_prefix="Refusing to delete namespace",
        )
        if ns_obj is None:
            _remove_kubeconfig()
            _say(f"==> Chamber namespace '{self.chamber_namespace}' does not exist; cleanup complete.")
            return

        del_proc = self.host_kubectl(
            ["delete", "namespace", "--ignore-not-found", "--", self.chamber_namespace],
            check=False,
        )
        if del_proc.returncode != 0:
            err_msg = (del_proc.stderr or "").strip()
            raise RuntimeError(
                f"Failed to delete chamber namespace '{self.chamber_namespace}' "
                f"(exit {del_proc.returncode}): {err_msg}"
            )

        _remove_kubeconfig()
        _say(f"==> Chamber '{self.chamber_namespace}' cleanup complete.")


def verify_chamber_control_plane_health(
    mgr: ChamberManager,
    baseline: ChamberHealthSnapshot | None = None,
    *,
    components: dict[str, str] | None = None,
    retries: int = 1,
    retry_delay_sec: float = 0.5,
    stop_check: Callable[[], bool] | None = None,
) -> tuple[bool, list[str], ChamberHealthSnapshot]:
    """Verify chamber control-plane deployments are Ready with no restarts or pod replacements since `baseline`."""
    attempts = 1 + max(0, int(retries))
    snap = ChamberHealthSnapshot(query_ok=False, error="not queried")
    for attempt in range(attempts):
        snap = (
            mgr.check_chamber_health_snapshot(components=components)
            if components is not None
            else mgr.check_chamber_health_snapshot()
        )
        if snap.query_ok:
            break
        if attempt + 1 < attempts:
            if stop_check is not None and stop_check():
                break
            if retry_delay_sec > 0:
                time.sleep(retry_delay_sec)
            if stop_check is not None and stop_check():
                break
    if not snap.query_ok:
        return False, [f"failed to query chamber control-plane pods: {snap.error or 'unknown error'}"], snap

    issues: list[str] = []
    for dep_name in sorted(snap.components.keys()):
        cur = snap.components[dep_name]
        if cur.total_pods <= 0 or cur.ready_pods <= 0 or cur.ready_pods < cur.total_pods:
            issues.append(f"{dep_name} unready ({cur.ready_pods}/{cur.total_pods} pods ready)")
        if baseline is not None and baseline.query_ok and dep_name in baseline.components:
            base_st = baseline.components[dep_name]
            if cur.restart_count > base_st.restart_count:
                issues.append(
                    f"{dep_name} restarted during replay "
                    f"(restartCount {base_st.restart_count} -> {cur.restart_count})"
                )
            if base_st.pod_uids and cur.pod_uids and set(cur.pod_uids) != set(base_st.pod_uids):
                issues.append(f"{dep_name} pod replaced during replay")
    return len(issues) == 0, issues, snap


@dataclass
class ClusterStatusSnapshot:
    """Snapshot of JobSets, Kueue Workloads, ClusterQueues, and KWOK Pods."""

    jobsets_total: int = 0
    jobsets_active: int = 0
    jobsets_completed: int = 0
    jobsets_failed: int = 0
    jobsets_suspended: int = 0
    completed_job_ids: set[str] = field(default_factory=set)

    workloads_admitted: int = 0
    workloads_quota_reserved: int = 0
    workloads_pending: int = 0
    workloads_finished: int = 0
    workloads_evicted: int = 0
    workloads_query_ok: bool = False
    reachable: bool = True
    present_workload_keys: set[tuple[str, str]] = field(default_factory=set)
    finished_workload_keys: set[tuple[str, str]] = field(default_factory=set)
    evicted_workload_keys: set[tuple[str, str]] = field(default_factory=set)
    raw_workloads: list[dict[str, Any]] = field(default_factory=list)

    pods_running: int = 0
    pods_pending: int = 0
    pods_succeeded: int = 0
    pods_failed: int = 0

    cq_summary: list[str] = field(default_factory=list)
    cq_admitted_by_name: dict[str, int] = field(default_factory=dict)
    cq_pending_by_name: dict[str, int] = field(default_factory=dict)


def query_cluster_status(
    mgr: ChamberManager,
    accel_resource: str | None = None,
    *,
    workload_namespaces: list[str] | tuple[str, ...] | set[str] | None = None,
    include_kueue_workloads: bool = False,
    fast_fail: bool = False,
    request_timeout: float = 3.0,
) -> ClusterStatusSnapshot:
    """Query current JobSets, Kueue Workloads, ClusterQueues, and Pods from the KWOK cluster via HTTPS."""
    snap = ClusterStatusSnapshot()
    ns_filter = set(workload_namespaces) if workload_namespaces else None
    req_kwargs: dict[str, Any] = (
        {"max_attempts": 1, "timeout": request_timeout, "allow_reconnect": False}
        if fast_fail
        else {}
    )
    any_query_ok = False

    # 1. ClusterQueues status
    try:
        st_code, cq_raw = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", **req_kwargs)
        if st_code == 200 and cq_raw:
            any_query_ok = True
            cq_data = json.loads(cq_raw.decode("utf-8"))
            for item in cq_data.get("items", []):
                name = item.get("metadata", {}).get("name", "?")
                st = item.get("status", {}) or {}
                adm = int(st.get("admittedWorkloads") or 0)
                pend = int(st.get("pendingWorkloads") or 0)
                snap.workloads_admitted += adm
                snap.workloads_pending += pend
                snap.cq_admitted_by_name[name] = adm
                snap.cq_pending_by_name[name] = pend

                accel_used = ""
                if accel_resource:
                    for flv in st.get("flavorsReservation", []) or []:
                        for res in flv.get("resources", []) or []:
                            if res.get("name") == accel_resource:
                                accel_used = f",{accel_resource.split('/')[-1]}={res.get('total', '0')}"
                snap.cq_summary.append(f"{name}[adm={adm},pend={pend}{accel_used}]")
    except Exception:
        if fast_fail:
            snap.reachable = False
            return snap

    # 2. JobSets status
    try:
        if ns_filter and (len(ns_filter) > 1 or mgr.workload_namespace not in ns_filter):
            js_path = "/apis/jobset.x-k8s.io/v1alpha2/jobsets"
        else:
            js_path = f"/apis/jobset.x-k8s.io/v1alpha2/namespaces/{mgr.workload_namespace}/jobsets"
        st_code, js_raw = mgr.api_request("GET", js_path, **req_kwargs)
        if st_code == 200 and js_raw:
            any_query_ok = True
            js_data = json.loads(js_raw.decode("utf-8"))
            items = [
                it
                for it in js_data.get("items", [])
                if not ns_filter or (it.get("metadata") or {}).get("namespace", "default") in ns_filter
            ]
            snap.jobsets_total = len(items)
            for item in items:
                meta = item.get("metadata", {}) or {}
                jid = (meta.get("annotations") or {}).get("kueue-optimizer.gke.io/job-id") or (
                    meta.get("labels") or {}
                ).get("kueue-optimizer.gke.io/job-id")
                spec = item.get("spec", {}) or {}
                st = item.get("status", {}) or {}
                conds = {c.get("type"): c.get("status") for c in (st.get("conditions") or [])}
                if conds.get("Completed") == "True":
                    snap.jobsets_completed += 1
                    snap.workloads_finished += 1
                    if jid:
                        snap.completed_job_ids.add(str(jid))
                elif conds.get("Failed") == "True":
                    snap.jobsets_failed += 1
                    snap.workloads_finished += 1
                    if jid:
                        snap.completed_job_ids.add(str(jid))
                elif spec.get("suspend") is True:
                    snap.jobsets_suspended += 1
                else:
                    snap.jobsets_active += 1
    except Exception:
        if fast_fail and not any_query_ok:
            snap.reachable = False
            return snap

    # 3. Optional Kueue Workloads status (counts non-JobSet workflows such as Job, Deployment, LWS, Ray, Pod)
    if include_kueue_workloads:
        try:
            st_wl, raw_wl = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/workloads", **req_kwargs)
            if st_wl == 200 and raw_wl:
                any_query_ok = True
                snap.workloads_query_ok = True
                items = json.loads(raw_wl.decode("utf-8")).get("items", [])
                adm_cnt = quota_res_cnt = pend_cnt = finished_cnt = evicted_cnt = 0
                scoped_items = [
                    it
                    for it in items
                    if not ns_filter or (it.get("metadata") or {}).get("namespace", "default") in ns_filter
                ]
                js_wl_owners = {
                    (
                        (it.get("metadata") or {}).get("namespace", "default"),
                        str(oref.get("name")),
                    )
                    for it in scoped_items
                    for oref in ((it.get("metadata") or {}).get("ownerReferences") or [])
                    if isinstance(oref, dict) and str(oref.get("kind") or "") == "JobSet" and oref.get("name")
                }
                top_level_workloads: list[dict[str, Any]] = []
                for it in scoped_items:
                    meta = it.get("metadata") or {}
                    ns = meta.get("namespace", "default")
                    wl_key = (str(ns), str(meta.get("name") or ""))
                    if wl_key[1]:
                        snap.present_workload_keys.add(wl_key)
                    orefs = [o for o in (meta.get("ownerReferences") or []) if isinstance(o, dict)]
                    if js_wl_owners and not any(str(o.get("kind") or "") == "JobSet" for o in orefs):
                        parent_js = (meta.get("labels") or {}).get("jobset.sigs.k8s.io/jobset-name")
                        if parent_js and (ns, str(parent_js)) in js_wl_owners:
                            continue
                    top_level_workloads.append(it)
                    raw_conds = (it.get("status") or {}).get("conditions") or []
                    conds = {c.get("type"): c.get("status") for c in raw_conds}
                    fin_cond = next((c for c in raw_conds if c.get("type") == "Finished"), None)
                    fin_true = bool(fin_cond and fin_cond.get("status") == "True")
                    fin_succeeded = bool(fin_true and str(fin_cond.get("reason") or "") == "Succeeded")
                    is_deactivated = (it.get("spec") or {}).get("active") is False and conds.get("Admitted") != "True"
                    is_group_wl = (
                        str((meta.get("annotations") or {}).get("kueue.x-k8s.io/is-group-workload") or "") == "true"
                    )
                    is_evicted_or_preempted = (
                        conds.get("Evicted") == "True" or conds.get("Preempted") == "True"
                    )
                    if is_evicted_or_preempted and wl_key[1] and not fin_succeeded:
                        snap.evicted_workload_keys.add(wl_key)
                    if fin_true or is_deactivated:
                        finished_cnt += 1
                        if wl_key[1] and (fin_succeeded or is_deactivated or not (is_group_wl and is_evicted_or_preempted)):
                            snap.finished_workload_keys.add(wl_key)
                    elif is_evicted_or_preempted:
                        evicted_cnt += 1
                        pend_cnt += 1
                    elif conds.get("Admitted") == "True":
                        adm_cnt += 1
                    elif conds.get("QuotaReserved") == "True":
                        quota_res_cnt += 1
                    else:
                        pend_cnt += 1
                snap.raw_workloads = top_level_workloads
                if scoped_items:
                    snap.workloads_admitted = adm_cnt
                    snap.workloads_quota_reserved = quota_res_cnt
                    snap.workloads_pending = pend_cnt
                    snap.workloads_finished = max(snap.workloads_finished, finished_cnt)
                    snap.workloads_evicted = evicted_cnt
        except Exception:
            if fast_fail and not any_query_ok:
                snap.reachable = False
                return snap

    # 4. Pods phase summary
    try:
        if ns_filter and (len(ns_filter) > 1 or mgr.workload_namespace not in ns_filter):
            pod_path = "/api/v1/pods"
        else:
            pod_path = f"/api/v1/namespaces/{mgr.workload_namespace}/pods"
        st_code, pod_raw = mgr.api_request("GET", pod_path, **req_kwargs)
        if st_code == 200 and pod_raw:
            any_query_ok = True
            pod_data = json.loads(pod_raw.decode("utf-8"))
            for item in pod_data.get("items", []):
                if ns_filter and (item.get("metadata") or {}).get("namespace", "default") not in ns_filter:
                    continue
                p = (item.get("status", {}) or {}).get("phase", "")
                if p == "Running":
                    snap.pods_running += 1
                elif p == "Pending":
                    snap.pods_pending += 1
                elif p == "Succeeded":
                    snap.pods_succeeded += 1
                elif p == "Failed":
                    snap.pods_failed += 1
    except Exception:
        pass

    snap.reachable = any_query_ok
    return snap
