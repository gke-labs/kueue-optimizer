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

"""KWOK HTTPS/SSA client, port-forward helpers, and kubectl wrappers for ChamberManager."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import http.client
import json
import math
import re
import ssl
import subprocess
import sys
import threading
import time
from typing import Any

from chamber.constants import (
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEPLOY_DIR,
    REQUIRED_KWOK_CRDS,
)
from chamber.registry import _wait_localhost_port_free
from chamber.yaml_utils import describe_k8s_obj_header, obj_to_pretty_yaml

# Unified Kind -> (default_api_version, plural_resource_name, is_cluster_scoped) mapping shared across
# SSA apply, DELETE helpers, and runner replay.
RESOURCE_API_INFO: dict[str, tuple[str, str, bool]] = {
    "Node": ("v1", "nodes", True),
    "Namespace": ("v1", "namespaces", True),
    "Secret": ("v1", "secrets", False),
    "ConfigMap": ("v1", "configmaps", False),
    "Service": ("v1", "services", False),
    "ServiceAccount": ("v1", "serviceaccounts", False),
    "Pod": ("v1", "pods", False),
    "Job": ("batch/v1", "jobs", False),
    "Deployment": ("apps/v1", "deployments", False),
    "StatefulSet": ("apps/v1", "statefulsets", False),
    "ReplicaSet": ("apps/v1", "replicasets", False),
    "LeaderWorkerSet": ("leaderworkerset.x-k8s.io/v1", "leaderworkersets", False),
    "RayJob": ("ray.io/v1", "rayjobs", False),
    "RayCluster": ("ray.io/v1", "rayclusters", False),
    "RayService": ("ray.io/v1", "rayservices", False),
    "JobSet": ("jobset.x-k8s.io/v1alpha2", "jobsets", False),
    "Topology": ("kueue.x-k8s.io/v1beta2", "topologies", True),
    "ResourceFlavor": ("kueue.x-k8s.io/v1beta2", "resourceflavors", True),
    "AdmissionCheck": ("kueue.x-k8s.io/v1beta2", "admissionchecks", True),
    "MultiKueueConfig": ("kueue.x-k8s.io/v1beta2", "multikueueconfigs", True),
    "MultiKueueCluster": ("kueue.x-k8s.io/v1beta2", "multikueueclusters", True),
    "ProvisioningRequestConfig": ("kueue.x-k8s.io/v1beta2", "provisioningrequestconfigs", True),
    "WorkloadPriorityClass": ("kueue.x-k8s.io/v1beta2", "workloadpriorityclasses", True),
    "PriorityClass": ("scheduling.k8s.io/v1", "priorityclasses", True),
    "RuntimeClass": ("node.k8s.io/v1", "runtimeclasses", True),
    "Cohort": ("kueue.x-k8s.io/v1beta2", "cohorts", True),
    "ClusterQueue": ("kueue.x-k8s.io/v1beta2", "clusterqueues", True),
    "LocalQueue": ("kueue.x-k8s.io/v1beta2", "localqueues", False),
    "Workload": ("kueue.x-k8s.io/v1beta2", "workloads", False),
    "Stage": ("kwok.x-k8s.io/v1alpha1", "stages", True),
    "MutatingWebhookConfiguration": ("admissionregistration.k8s.io/v1", "mutatingwebhookconfigurations", True),
    "ValidatingWebhookConfiguration": ("admissionregistration.k8s.io/v1", "validatingwebhookconfigurations", True),
    "ClusterRole": ("rbac.authorization.k8s.io/v1", "clusterroles", True),
    "ClusterRoleBinding": ("rbac.authorization.k8s.io/v1", "clusterrolebindings", True),
    "Role": ("rbac.authorization.k8s.io/v1", "roles", False),
    "RoleBinding": ("rbac.authorization.k8s.io/v1", "rolebindings", False),
}

CLUSTER_SCOPED_KINDS: frozenset[str] = frozenset(
    k for k, (_, _, is_cluster_scoped) in RESOURCE_API_INFO.items() if is_cluster_scoped
)
RESOURCE_PLURAL_MAP: dict[str, str] = {k: plural for k, (_, plural, _) in RESOURCE_API_INFO.items()}

_FALLBACK_INIT_LOCK = threading.Lock()


def resource_rest_path(
    api_version: str,
    kind: str,
    name: str,
    namespace: str | None = None,
    *,
    default_namespace: str = "default",
) -> str:
    """Build the Kubernetes REST API path for an object using unified GVK/plural/scope metadata."""
    clean_name = str(name or "").strip()
    if not clean_name:
        raise ValueError(f"Resource name must be non-empty for kind {kind!r}.")
    info = RESOURCE_API_INFO.get(kind)
    if info is not None:
        default_api, plural, is_cluster_scoped = info
        known_kind = True
    else:
        kind_lower = kind.lower()
        if kind_lower.endswith("y") and len(kind_lower) > 1 and kind_lower[-2] not in "aeiou":
            plural = f"{kind_lower[:-1]}ies"
        elif kind_lower.endswith(("s", "x", "z", "ch", "sh")):
            plural = f"{kind_lower}es"
        else:
            plural = f"{kind_lower}s"
        default_api = api_version or "v1"
        is_cluster_scoped = False
        known_kind = False

    eff_api = (api_version or "").strip() or default_api
    prefix = "/api/v1" if eff_api == "v1" else f"/apis/{eff_api}"
    if is_cluster_scoped:
        return f"{prefix}/{plural}/{clean_name}"
    eff_ns = str(namespace or "").strip()
    if not eff_ns and known_kind:
        eff_ns = str(default_namespace or "").strip()
    if eff_ns:
        return f"{prefix}/namespaces/{eff_ns}/{plural}/{clean_name}"
    return f"{prefix}/{plural}/{clean_name}"


def _is_secret_path(path: str) -> bool:
    clean = path.split("?", 1)[0].lower()
    return clean.endswith("/secrets") or "/secrets/" in clean


def _redact_secret_dict(doc: dict[str, Any], *, force_secret: bool = False) -> dict[str, Any]:
    kind = str(doc.get("kind") or "")
    if (kind == "List" or kind.endswith("List")) and isinstance(doc.get("items"), list):
        item_force_secret = force_secret or kind == "SecretList"
        out = dict(doc)
        out["items"] = [
            _redact_secret_dict(it, force_secret=item_force_secret) if isinstance(it, dict) else it
            for it in doc["items"]
        ]
        return out
    if not force_secret and kind != "Secret":
        return doc
    redacted = dict(doc)
    for secret_field in ("data", "stringData"):
        val = redacted.get(secret_field)
        if isinstance(val, dict):
            redacted[secret_field] = {k: "<REDACTED>" for k in val}
        elif val is not None:
            redacted[secret_field] = "<REDACTED>"
    meta = redacted.get("metadata")
    if isinstance(meta, dict):
        anns = meta.get("annotations")
        if isinstance(anns, dict) and "kubectl.kubernetes.io/last-applied-configuration" in anns:
            new_meta = dict(meta)
            new_anns = dict(anns)
            new_anns["kubectl.kubernetes.io/last-applied-configuration"] = "<REDACTED>"
            new_meta["annotations"] = new_anns
            redacted["metadata"] = new_meta
    return redacted


def _redact_obj_for_logging(obj: Any, *, path: str = "", force_secret: bool = False) -> Any:
    """Redact Secret data/stringData before formatting objects into stderr or exception traces."""
    is_sec_path = force_secret or _is_secret_path(path)
    if obj is None:
        return None
    if isinstance(obj, dict):
        return _redact_secret_dict(obj, force_secret=is_sec_path)
    if isinstance(obj, list):
        return [
            _redact_secret_dict(it, force_secret=is_sec_path) if isinstance(it, dict) else it
            for it in obj
        ]
    if isinstance(obj, bytes):
        text = obj.decode("utf-8", errors="replace")
    elif isinstance(obj, str):
        text = obj
    else:
        return "<REDACTED Secret payload>" if is_sec_path else obj

    stripped = text.strip()
    if not stripped:
        return stripped
    try:
        parsed_json = json.loads(stripped)
        if isinstance(parsed_json, dict):
            return _redact_secret_dict(parsed_json, force_secret=is_sec_path)
        if isinstance(parsed_json, list):
            return [
                _redact_secret_dict(it, force_secret=is_sec_path) if isinstance(it, dict) else it
                for it in parsed_json
            ]
    except Exception:
        pass
    try:
        import yaml  # type: ignore

        loaded = [d for d in yaml.safe_load_all(stripped) if d is not None]
        if loaded:
            redacted_docs = [
                _redact_secret_dict(d, force_secret=is_sec_path) if isinstance(d, dict) else d
                for d in loaded
            ]
            return redacted_docs[0] if len(redacted_docs) == 1 else redacted_docs
    except Exception:
        pass
    if is_sec_path or re.search(r'(?:"kind"\s*:\s*"Secret"|\bkind\s*:\s*Secret\b)', stripped):
        return "<REDACTED Secret payload>"
    return text


_KUBECTL_PORT_FORWARD_BOUND_RE = re.compile(r"Forwarding from 127\.0\.0\.1:(\d+)\s*->")


@dataclass
class PortForwardMonitor:
    """Tracks 127.0.0.1 bind confirmation and bounded stderr capture for kubectl port-forward."""

    bound_port: int | None
    _stderr_lines: deque[str]
    _stderr_done: threading.Event
    _stderr_lock: threading.Lock

    def stderr_text(self, join_timeout: float = 0.0) -> str:
        """Return captured stderr lines, optionally waiting for the stderr drainer to finish."""
        if join_timeout > 0:
            self._stderr_done.wait(timeout=join_timeout)
        with self._stderr_lock:
            return "\n".join(self._stderr_lines)


def wait_for_kubectl_port_forward(
    proc: subprocess.Popen[Any],
    *,
    timeout_sec: float = 10.0,
) -> PortForwardMonitor:
    """Drain stdout/stderr of kubectl port-forward and wait for 127.0.0.1 bind confirmation.

    Daemon drainer threads keep reading stdout/stderr for the lifetime of `proc` so kubectl
    never blocks on a full OS pipe buffer during long runs, while retaining the last stderr
    lines for error reporting when startup fails.
    """
    bound_event = threading.Event()
    stdout_done = threading.Event()
    stderr_done = threading.Event()
    stderr_lock = threading.Lock()
    bound_ports: list[int] = []
    stderr_lines: deque[str] = deque(maxlen=20)

    def _drain_stdout() -> None:
        stream = getattr(proc, "stdout", None)
        if stream is None:
            stdout_done.set()
            return
        try:
            for raw_line in stream:
                line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, bytes) else str(raw_line)
                if not bound_event.is_set():
                    match = _KUBECTL_PORT_FORWARD_BOUND_RE.search(line)
                    if match:
                        bound_ports.append(int(match.group(1)))
                        bound_event.set()
        except Exception:
            pass
        finally:
            try:
                stream.close()
            except Exception:
                pass
            stdout_done.set()

    def _drain_stderr() -> None:
        stream = getattr(proc, "stderr", None)
        if stream is None:
            stderr_done.set()
            return
        try:
            for raw_line in stream:
                line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, bytes) else str(raw_line)
                stripped = line.strip()
                if stripped:
                    with stderr_lock:
                        stderr_lines.append(stripped)
        except Exception:
            pass
        finally:
            try:
                stream.close()
            except Exception:
                pass
            stderr_done.set()

    threading.Thread(target=_drain_stdout, daemon=True, name="kubectl-pf-stdout").start()
    threading.Thread(target=_drain_stderr, daemon=True, name="kubectl-pf-stderr").start()

    deadline = time.monotonic() + max(0.0, timeout_sec)
    while True:
        if bound_event.is_set():
            return PortForwardMonitor(
                bound_port=bound_ports[0],
                _stderr_lines=stderr_lines,
                _stderr_done=stderr_done,
                _stderr_lock=stderr_lock,
            )
        if proc.poll() is not None:
            stdout_done.wait(timeout=0.5)
            stderr_done.wait(timeout=0.5)
            return PortForwardMonitor(
                bound_port=bound_ports[0] if bound_event.is_set() else None,
                _stderr_lines=stderr_lines,
                _stderr_done=stderr_done,
                _stderr_lock=stderr_lock,
            )
        if stdout_done.is_set() and not bound_event.is_set():
            stderr_done.wait(timeout=0.2)
            return PortForwardMonitor(
                bound_port=None,
                _stderr_lines=stderr_lines,
                _stderr_done=stderr_done,
                _stderr_lock=stderr_lock,
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return PortForwardMonitor(
                bound_port=None,
                _stderr_lines=stderr_lines,
                _stderr_done=stderr_done,
                _stderr_lock=stderr_lock,
            )
        bound_event.wait(timeout=min(0.1, remaining))


class ChamberK8sClientMixin:
    """Mixin providing host/KWOK kubectl execution, port-forward management, and direct HTTPS SSA calls."""

    def _get_init_lock(self) -> threading.Lock:
        lock = getattr(self, "_init_lock", None)
        if lock is None:
            return _FALLBACK_INIT_LOCK
        return lock

    def _get_ssl_ctx(self) -> ssl.SSLContext:
        ctx = self._ssl_ctx
        if ctx is not None:
            return ctx
        with self._get_init_lock():
            if self._ssl_ctx is None:
                pki_dir = self.ensure_pki(prefer_cluster=True)
                new_ctx = ssl.create_default_context(cafile=str(pki_dir / "ca.crt"))
                if hasattr(ssl, "VERIFY_X509_STRICT"):
                    new_ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
                new_ctx.load_cert_chain(
                    certfile=str(pki_dir / "admin.crt"),
                    keyfile=str(pki_dir / "admin.key"),
                )
                self._ssl_ctx = new_ctx
            return self._ssl_ctx

    def _get_https_conns_state(self) -> tuple[threading.Lock, set[http.client.HTTPSConnection]]:
        lock = getattr(self, "_conns_lock", None)
        conns = getattr(self, "_https_conns", None)
        if lock is None or conns is None:
            with self._get_init_lock():
                if getattr(self, "_conns_lock", None) is None:
                    self._conns_lock = threading.Lock()
                if getattr(self, "_https_conns", None) is None:
                    self._https_conns = set()
                lock = self._conns_lock
                conns = self._https_conns
        return lock, conns

    def _close_https_conns(self) -> None:
        """Close and clear all tracked keep-alive HTTPSConnection sockets."""
        conns_lock, conns_set = self._get_https_conns_state()
        with conns_lock:
            to_close = list(conns_set)
            conns_set.clear()
        for conn in to_close:
            try:
                conn.close()
            except Exception:
                pass
        self._tls_local = threading.local()

    def _get_https_conn(self, timeout: float = 30.0) -> http.client.HTTPSConnection:
        conn: http.client.HTTPSConnection | None = getattr(self._tls_local, "conn", None)
        if conn is None:
            conn = http.client.HTTPSConnection(
                "127.0.0.1",
                self.apiserver_port,
                context=self._get_ssl_ctx(),
                timeout=timeout,
            )
            conns_lock, conns_set = self._get_https_conns_state()
            with conns_lock:
                conns_set.add(conn)
            self._tls_local.conn = conn
        else:
            conn.timeout = timeout
            if conn.sock is not None:
                try:
                    conn.sock.settimeout(timeout)
                except OSError:
                    pass
        return conn

    def _probe_apiserver_ready(self, timeout: float = 2.0) -> bool:
        """Return True if the local port-forwarded KWOK kube-apiserver responds 200 on /readyz."""
        conn: http.client.HTTPSConnection | None = None
        try:
            conn = http.client.HTTPSConnection(
                "127.0.0.1",
                self.apiserver_port,
                context=self._get_ssl_ctx(),
                timeout=timeout,
            )
            conn.request("GET", "/readyz")
            resp = conn.getresponse()
            resp.read()
            return resp.status == 200
        except Exception:
            return False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    @staticmethod
    def _escape_ere(value: str) -> str:
        """Escape POSIX ERE metacharacters without escaping '-' (undefined outside [...] on BSD/macOS pkill)."""
        return re.sub(r"([.^$*+?()\[\]{}|\\])", r"\\\1", value)

    def _pkill_chamber_port_forward(self, service: str, port_mapping: str | None = None) -> bool:
        """Terminate stale kubectl port-forward processes strictly matching this chamber's exact namespace.

        Returns True if pkill signalled at least one matching process (exit code 0), False otherwise.
        """
        ns = self._escape_ere(self.chamber_namespace)
        svc = self._escape_ere(service)
        pattern = rf"(^|/)kubectl -n {ns} port-forward (--address [^ ]+ )?svc/{svc}"
        if port_mapping:
            pattern += rf" {self._escape_ere(port_mapping)}( --address [^ ]+)?$"
        else:
            pattern += r"( |$)"
        try:
            proc = subprocess.run(
                ["pkill", "-f", pattern],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return proc.returncode == 0
        except FileNotFoundError:
            return False

    @staticmethod
    def _terminate_and_reap_proc(proc: subprocess.Popen[Any] | None, *, wait_timeout: float = 2.0) -> None:
        """Terminate (if still running) and reap a child subprocess."""
        if proc is None:
            return
        if proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=wait_timeout)
            except Exception:
                try:
                    proc.kill()
                    proc.wait(timeout=wait_timeout)
                except Exception:
                    pass
        else:
            try:
                proc.wait(timeout=1.0)
            except Exception:
                pass

    def _spawn_and_probe_port_forward(
        self,
        *,
        service: str,
        requested_port: int,
        target_port: int,
        probe_fn: Callable[[int], bool],
        probe_attempts: int = 10,
        probe_step_sec: float = 0.3,
        probe_deadline: float | None = None,
        bind_timeout_sec: float = 10.0,
        popen_fn: Callable[..., subprocess.Popen[Any]] = subprocess.Popen,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> tuple[subprocess.Popen[bytes] | None, int | None, str]:
        """Spawn `kubectl port-forward`, wait for 127.0.0.1 bind confirmation, and probe readiness."""
        proc = popen_fn(
            [
                "kubectl",
                "-n",
                self.chamber_namespace,
                "port-forward",
                "--address",
                "127.0.0.1",
                f"svc/{service}",
                f"{requested_port}:{target_port}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            monitor = wait_for_kubectl_port_forward(proc, timeout_sec=bind_timeout_sec)
            bound_port = monitor.bound_port
            if (
                bound_port is not None
                and proc.poll() is None
                and (requested_port == 0 or bound_port == requested_port)
            ):
                for _ in range(max(1, int(probe_attempts))):
                    if proc.poll() is not None:
                        break
                    if probe_fn(bound_port):
                        if proc.poll() is None:
                            return proc, bound_port, ""
                        break
                    if probe_deadline is not None and monotonic_fn() >= probe_deadline:
                        break
                    sleep_fn(probe_step_sec)
        except BaseException:
            self._terminate_and_reap_proc(proc)
            raise

        self._terminate_and_reap_proc(proc)
        return None, None, monitor.stderr_text(join_timeout=0.5)

    def _start_or_restart_apiserver_pf_locked(self, timeout_sec: float = 60.0) -> None:
        """Start (or restart) kubectl port-forward to svc/kwok-kube-apiserver. Caller must hold _pf_lock."""
        if self._apiserver_pf_proc is not None and self._apiserver_pf_proc.poll() is not None:
            self._terminate_and_reap_proc(self._apiserver_pf_proc)
            self._apiserver_pf_proc = None

        if self._probe_apiserver_ready(timeout=1.5):
            return

        if self._apiserver_pf_proc is not None:
            self._terminate_and_reap_proc(self._apiserver_pf_proc)
            self._apiserver_pf_proc = None

        self._pkill_chamber_port_forward("kwok-kube-apiserver", f"{self.apiserver_port}:6443")

        if not _wait_localhost_port_free(self.apiserver_port, wait_sec=1.5):
            raise RuntimeError(
                f"Local apiserver port 127.0.0.1:{self.apiserver_port} is already in use by another "
                f"process/chamber; refusing to connect to an unverified listener for namespace "
                f"'{self.chamber_namespace}'."
            )

        deadline = time.monotonic() + timeout_sec
        last_stderr = ""
        while time.monotonic() < deadline:
            rem = deadline - time.monotonic()
            proc, _, attempt_stderr = self._spawn_and_probe_port_forward(
                service="kwok-kube-apiserver",
                requested_port=self.apiserver_port,
                target_port=6443,
                probe_fn=lambda _p: self._probe_apiserver_ready(timeout=1.5),
                probe_attempts=10,
                probe_step_sec=0.3,
                probe_deadline=deadline,
                bind_timeout_sec=min(10.0, max(0.5, rem)),
                popen_fn=subprocess.Popen,
                sleep_fn=time.sleep,
                monotonic_fn=time.monotonic,
            )
            if proc is not None:
                self._apiserver_pf_proc = proc
                return
            if attempt_stderr:
                last_stderr = attempt_stderr
            if time.monotonic() >= deadline:
                break
            time.sleep(0.5)

        err_detail = f": {last_stderr}" if last_stderr else ""
        raise RuntimeError(
            f"Timed out waiting to connect to KWOK kube-apiserver in namespace '{self.chamber_namespace}' "
            f"on localhost:{self.apiserver_port}{err_detail}"
        )

    def api_request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
        content_type: str | None = None,
        *,
        max_attempts: int | None = None,
        timeout: float = 30.0,
        allow_reconnect: bool = True,
        retry_non_idempotent: bool = False,
    ) -> tuple[int, bytes]:
        """Perform a direct HTTPS request against the KWOK kube-apiserver with optional auto-reconnect.

        Retries transient HTTP 5xx and post-connect transport errors only for idempotent methods
        (non-POST) unless `retry_non_idempotent=True`. HTTP 429 and pre-connect ConnectionRefusedError
        may still retry safely because the request was not committed by the server.
        """
        hdrs = {"Accept": "application/json", "Connection": "keep-alive" if allow_reconnect else "close"}
        if content_type:
            hdrs["Content-Type"] = content_type
        if headers:
            hdrs.update(headers)
        attempts = max(1, int(max_attempts)) if max_attempts is not None else (6 if allow_reconnect else 1)
        can_retry_after_send = method.upper() != "POST" or bool(retry_non_idempotent)
        for attempt in range(attempts):
            conn: http.client.HTTPSConnection | None = None
            dedicated_conn = not allow_reconnect
            try:
                if dedicated_conn:
                    conn = http.client.HTTPSConnection(
                        "127.0.0.1",
                        self.apiserver_port,
                        context=self._get_ssl_ctx(),
                        timeout=timeout,
                    )
                else:
                    conn = self._get_https_conn(timeout=timeout)
                conn.request(method, path, body=body, headers=hdrs)
                resp = conn.getresponse()
                data = resp.read()
                if attempt < attempts - 1:
                    if resp.status == 429:
                        delay = min(2.0, 0.25 * (attempt + 1))
                        raw_ra = resp.getheader("Retry-After") if hasattr(resp, "getheader") else None
                        if raw_ra:
                            try:
                                ra_sec = float(str(raw_ra).strip())
                                if math.isfinite(ra_sec) and ra_sec >= 0.0:
                                    delay = min(5.0, ra_sec)
                            except (TypeError, ValueError):
                                pass
                        time.sleep(delay)
                        continue
                    if resp.status in (500, 502, 503, 504) and can_retry_after_send:
                        time.sleep(min(2.0, 0.25 * (attempt + 1)))
                        continue
                return resp.status, data
            except Exception as exc:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    if not dedicated_conn:
                        conns_lock, conns_set = self._get_https_conns_state()
                        with conns_lock:
                            conns_set.discard(conn)
                if not dedicated_conn:
                    self._tls_local.conn = None
                can_retry_exc = (attempt < attempts - 1) and (
                    can_retry_after_send or isinstance(exc, ConnectionRefusedError)
                )
                if not can_retry_exc:
                    if body:
                        safe_body = _redact_obj_for_logging(body, path=path)
                        pretty_body = obj_to_pretty_yaml(safe_body).rstrip()
                        raise RuntimeError(
                            f"API request {method} {path} failed: {exc}\n"
                            f"\n--- Object YAML that caused the issue ({method} {path}) ---\n"
                            f"{pretty_body}\n---"
                        ) from exc
                    raise
                if allow_reconnect:
                    with self._pf_lock:
                        try:
                            self._start_or_restart_apiserver_pf_locked(timeout_sec=30.0)
                        except Exception:
                            pass
                time.sleep(min(1.0, 0.15 * (attempt + 1)))
            finally:
                if dedicated_conn and conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
        raise RuntimeError(f"Failed API request: {method} {path}")

    @staticmethod
    def _resource_ssa_path(
        doc: dict[str, Any],
        field_manager: str = "kueue-optimizer-runner",
        default_namespace: str = "default",
    ) -> str:
        api_version = str(doc.get("apiVersion", "v1"))
        kind = str(doc.get("kind", ""))
        meta = doc.get("metadata", {}) or {}
        name = str(meta.get("name", ""))
        ns = meta.get("namespace")
        base_path = resource_rest_path(
            api_version,
            kind,
            name,
            str(ns) if ns else None,
            default_namespace=default_namespace,
        )
        return f"{base_path}?fieldManager={field_manager}&force=true"

    def _fetch_existing_object_for_error(self, path: str) -> dict[str, Any] | list[dict[str, Any]] | None:
        """Best-effort GET of the target resource (or collection) when a create/update/delete fails."""
        clean_path = path.split("?", 1)[0]
        if clean_path.endswith("/status"):
            clean_path = clean_path[: -len("/status")]
        try:
            st, raw = self.api_request("GET", clean_path, max_attempts=1, timeout=5.0, allow_reconnect=False)
            if 200 <= st < 300 and raw:
                parsed = json.loads(raw.decode("utf-8", errors="replace"))
                if isinstance(parsed, dict) and parsed.get("kind") != "Status":
                    if "items" in parsed and isinstance(parsed.get("items"), list):
                        return [
                            _redact_secret_dict(it, force_secret=_is_secret_path(clean_path))
                            for it in parsed["items"]
                            if isinstance(it, dict)
                        ]
                    return _redact_secret_dict(parsed, force_secret=_is_secret_path(clean_path))
        except Exception:
            pass
        return None

    def _format_k8s_api_error(
        self,
        operation: str,
        path: str,
        status: int,
        data: bytes,
        obj: Any = None,
    ) -> str:
        """Format a detailed error message including the full API response and pretty-printed YAML of the object."""
        raw_err = data.decode("utf-8", errors="replace").strip()
        lines: list[str] = [f"{operation} {path} failed with HTTP {status}: {raw_err}"]

        try:
            err_json = json.loads(raw_err)
            if isinstance(err_json, dict) and err_json.get("kind") == "Status":
                msg = err_json.get("message")
                reason = err_json.get("reason")
                details = err_json.get("details") or {}
                causes = details.get("causes") or []
                if msg or reason:
                    lines.append(f"  Reason : {reason or 'Unknown'}")
                    lines.append(f"  Message: {msg or ''}")
                for c in causes:
                    if isinstance(c, dict):
                        c_field = c.get("field") or ""
                        c_reason = c.get("reason") or ""
                        c_msg = c.get("message") or ""
                        field_prefix = f"[{c_field}] " if c_field else ""
                        lines.append(f"  Cause  : {field_prefix}{c_reason}: {c_msg}")
        except Exception:
            pass

        server_obj = self._fetch_existing_object_for_error(path)

        if obj is not None:
            safe_obj = _redact_obj_for_logging(obj, path=path)
            hdr = describe_k8s_obj_header(safe_obj)
            yaml_str = obj_to_pretty_yaml(safe_obj).rstrip()
            lines.append(f"\n--- Object YAML that caused the issue ({hdr}) ---")
            lines.append(yaml_str)
            lines.append("---")
            if isinstance(server_obj, dict):
                safe_srv = _redact_obj_for_logging(server_obj, path=path)
                srv_hdr = describe_k8s_obj_header(safe_srv)
                srv_yaml = obj_to_pretty_yaml(safe_srv).rstrip()
                lines.append(f"--- Existing Object YAML on API Server ({srv_hdr}) ---")
                lines.append(srv_yaml)
                lines.append("---")
        elif server_obj is not None:
            safe_srv = _redact_obj_for_logging(server_obj, path=path)
            hdr = describe_k8s_obj_header(safe_srv)
            yaml_str = obj_to_pretty_yaml(safe_srv).rstrip()
            lines.append(f"\n--- Object YAML that caused the issue ({hdr}) ---")
            lines.append(yaml_str)
            lines.append("---")

        return "\n".join(lines)

    def ssa_apply_doc(self, doc: dict[str, Any]) -> None:
        """Server-Side Apply a single Kubernetes manifest directly over keep-alive HTTPS."""
        default_ns = str(getattr(self, "workload_namespace", None) or "default")
        path = self._resource_ssa_path(doc, default_namespace=default_ns)
        payload = json.dumps(doc).encode("utf-8")
        status, data = self.api_request(
            "PATCH",
            path,
            body=payload,
            headers={"Content-Type": "application/apply-patch+yaml"},
        )
        if status < 200 or status >= 300:
            raise RuntimeError(
                self._format_k8s_api_error("SSA PATCH", path, status, data, obj=doc)
            )

    def ssa_apply_node_status(
        self,
        node_doc: dict[str, Any],
        *,
        stale_alloc_keys: Iterable[str] = (),
        stale_cap_keys: Iterable[str] = (),
    ) -> None:
        """Ensure Node .status.allocatable and .status.capacity match node_doc, clearing stale keys."""
        name = node_doc["metadata"]["name"]
        stale_alloc = tuple(k for k in stale_alloc_keys if k)
        stale_cap = tuple(k for k in stale_cap_keys if k)
        if stale_alloc or stale_cap:
            rm_status: dict[str, dict[str, None]] = {}
            if stale_alloc:
                rm_status["allocatable"] = {k: None for k in stale_alloc}
            if stale_cap:
                rm_status["capacity"] = {k: None for k in stale_cap}
            merge_path = f"/api/v1/nodes/{name}/status"
            merge_doc = {"status": rm_status}
            st_rm, data_rm = self.api_request(
                "PATCH",
                merge_path,
                body=json.dumps(merge_doc).encode("utf-8"),
                headers={"Content-Type": "application/merge-patch+json"},
            )
            if st_rm < 200 or st_rm >= 300:
                raise RuntimeError(
                    self._format_k8s_api_error("MERGE PATCH", merge_path, st_rm, data_rm, obj=merge_doc)
                )

        node_st = node_doc.get("status") or {}
        alloc = node_st.get("allocatable") or {}
        cap = node_st.get("capacity") or alloc
        status_doc = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": name},
            "status": {
                "allocatable": alloc,
                "capacity": cap,
            },
        }
        path = f"/api/v1/nodes/{name}/status?fieldManager=kueue-optimizer-runner&force=true"
        status, data = self.api_request(
            "PATCH",
            path,
            body=json.dumps(status_doc).encode("utf-8"),
            headers={"Content-Type": "application/apply-patch+yaml"},
        )
        if status < 200 or status >= 300:
            raise RuntimeError(
                self._format_k8s_api_error("SSA PATCH", path, status, data, obj=node_doc)
            )

    def api_delete(
        self,
        path: str,
        obj: Any = None,
        ignore_not_found: bool = True,
    ) -> tuple[int, bytes]:
        """Perform a DELETE against the KWOK kube-apiserver and pretty-print the object YAML on failure."""
        status, data = self.api_request("DELETE", path)
        if ignore_not_found and status == 404:
            return status, data
        if status < 200 or status >= 300:
            raise RuntimeError(
                self._format_k8s_api_error("DELETE", path, status, data, obj=obj)
            )
        return status, data

    def list_items(
        self,
        path: str,
        *,
        max_attempts: int | None = None,
        timeout: float = 30.0,
        allow_reconnect: bool = True,
    ) -> list[dict[str, Any]] | None:
        """GET a Kubernetes list endpoint and return its `items`, or None when the request did not succeed."""
        if max_attempts is not None or timeout != 30.0 or not allow_reconnect:
            st_code, raw = self.api_request(
                "GET",
                path,
                max_attempts=max_attempts,
                timeout=timeout,
                allow_reconnect=allow_reconnect,
            )
        else:
            st_code, raw = self.api_request("GET", path)
        if st_code != 200 or not raw:
            return None
        try:
            parsed = json.loads(raw.decode("utf-8", errors="replace"))
        except (ValueError, TypeError):
            return None
        if not isinstance(parsed, dict):
            return None
        items = parsed.get("items")
        return items if isinstance(items, list) else []

    def _get_executor(self) -> ThreadPoolExecutor:
        executor = self._executor
        if executor is not None:
            return executor
        with self._get_init_lock():
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=24)
            return self._executor

    def apply_manifests_parallel(
        self,
        docs: list[dict[str, Any]],
        max_workers: int = 24,
    ) -> None:
        """Apply manifests concurrently over persistent keep-alive TLS sockets (or sequentially when max_workers <= 1)."""
        if not docs:
            return
        limit = max(1, int(max_workers))
        if len(docs) == 1 or limit <= 1:
            for d in docs:
                self.ssa_apply_doc(d)
            return

        pool = self._get_executor()
        sem = threading.Semaphore(limit)

        def _bounded_apply(doc: dict[str, Any]) -> None:
            with sem:
                self.ssa_apply_doc(doc)

        futures = [pool.submit(_bounded_apply, d) for d in docs]
        for fut in as_completed(futures):
            fut.result()

    def ssa_apply_workload_status(
        self,
        *,
        name: str,
        namespace: str,
        status_body: dict[str, Any],
        api_version: str = "kueue.x-k8s.io/v1beta2",
        field_manager: str = "kueue-admission",
    ) -> None:
        """Apply a Kueue Workload `/status` subresource via Server-Side Apply."""
        status_path = (
            f"/apis/{api_version}/namespaces/{namespace}/workloads/{name}/status"
            f"?fieldManager={field_manager}&force=true"
        )
        ssa_doc = {
            "apiVersion": api_version,
            "kind": "Workload",
            "metadata": {"name": name, "namespace": namespace},
            "status": status_body,
        }
        st_code, raw = self.api_request(
            "PATCH",
            status_path,
            body=json.dumps(ssa_doc).encode("utf-8"),
            headers={"Content-Type": "application/apply-patch+yaml"},
        )
        if st_code < 200 or st_code >= 300:
            raise RuntimeError(
                self._format_k8s_api_error(
                    "SSA PATCH",
                    status_path,
                    st_code,
                    raw,
                    obj=ssa_doc,
                )
            )

    def apply_pre_admitted_workload(
        self,
        workload_doc: dict[str, Any],
        status_body: dict[str, Any],
    ) -> None:
        """Create/apply a Kueue Workload CR and immediately patch its `/status` subresource."""
        self.ssa_apply_doc(workload_doc)
        meta = workload_doc.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        name = str(meta.get("name") or "")
        api_version = str(workload_doc.get("apiVersion") or "kueue.x-k8s.io/v1beta2")
        self.ssa_apply_workload_status(
            name=name,
            namespace=ns,
            status_body=status_body,
            api_version=api_version,
        )

    def apply_pre_admitted_workloads_parallel(
        self,
        items: list[tuple[dict[str, Any], dict[str, Any]]],
    ) -> None:
        """Apply multiple pre-admitted Kueue Workloads + `/status` subresources concurrently."""
        if not items:
            return
        if len(items) == 1:
            self.apply_pre_admitted_workload(*items[0])
            return
        pool = self._get_executor()
        futures = [pool.submit(self.apply_pre_admitted_workload, wl_doc, st_doc) for wl_doc, st_doc in items]
        for fut in as_completed(futures):
            fut.result()

    def wait_for_pods_running(
        self,
        pod_keys: list[tuple[str, str]],
        timeout_sec: float = 90.0,
        *,
        require_ready: bool = False,
    ) -> None:
        """Wait until all specified `(namespace, pod_name)` pods reach Running (and Ready when requested) or Succeeded."""
        if not pod_keys:
            return
        target = set(pod_keys)
        unique_ns = {ns for ns, _ in target}
        pods_path = (
            f"/api/v1/namespaces/{next(iter(unique_ns))}/pods"
            if len(unique_ns) == 1
            else "/api/v1/pods"
        )
        last_ready_keys: set[tuple[str, str]] = set()
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            st, raw = self.api_request("GET", pods_path)
            if st == 200 and raw:
                ready_keys: set[tuple[str, str]] = set()
                failed_pods: list[str] = []
                for it in json.loads(raw.decode("utf-8")).get("items", []):
                    meta = it.get("metadata") or {}
                    p_key = (str(meta.get("namespace") or "default"), str(meta.get("name") or ""))
                    if p_key not in target:
                        continue
                    pod_status = it.get("status") or {}
                    phase = str(pod_status.get("phase") or "")
                    if phase == "Failed":
                        reason = str(pod_status.get("reason") or "")
                        msg = str(pod_status.get("message") or "")
                        detail = f" ({reason}: {msg})" if (reason or msg) else ""
                        failed_pods.append(f"{p_key[0]}/{p_key[1]}{detail}")
                    elif phase == "Succeeded":
                        ready_keys.add(p_key)
                    elif phase == "Running":
                        if not require_ready or any(
                            isinstance(c, dict) and c.get("type") == "Ready" and c.get("status") == "True"
                            for c in (pod_status.get("conditions") or [])
                        ):
                            ready_keys.add(p_key)
                if failed_pods:
                    sample_f = ", ".join(sorted(failed_pods)[:5])
                    raise RuntimeError(
                        f"{len(failed_pods)}/{len(target)} initial pod(s) entered Failed phase on KWOK nodes "
                        f"while waiting for startup ({sample_f})"
                    )
                last_ready_keys = ready_keys
                if target.issubset(ready_keys):
                    return
            time.sleep(0.25)
        state_desc = "Running and Ready" if require_ready else "Running phase"
        remaining = sorted(f"{ns}/{nm}" for ns, nm in (target - last_ready_keys))
        sample = ", ".join(remaining[:5]) + ("..." if len(remaining) > 5 else "")
        raise RuntimeError(
            f"Timed out waiting for {len(remaining)}/{len(target)} initial pod(s) "
            f"to reach {state_desc} on KWOK nodes ({sample})"
        )

    @staticmethod
    def _run_kubectl(
        cmd: list[str],
        input_text: str | None = None,
        check: bool = True,
        timeout: float = 300.0,
        stream_output: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        proc = subprocess.run(
            cmd,
            input=input_text,
            capture_output=not stream_output,
            text=True,
            check=False,
            timeout=timeout,
        )
        if proc.returncode != 0:
            is_mutating = any(
                verb in cmd for verb in ("apply", "create", "patch", "replace", "delete")
            )
            if check or is_mutating:
                if not stream_output:
                    if proc.stdout:
                        sys.stderr.write(proc.stdout)
                    if proc.stderr:
                        sys.stderr.write(proc.stderr)
                    sys.stderr.flush()
                    err_lower = (proc.stderr or "").lower()
                    if "invalid_rapt" in err_lower or "gke-gcloud-auth-plugin" in err_lower:
                        print(
                            "\n==> ERROR: Host cluster GKE credentials expired (invalid_rapt / gke-gcloud-auth-plugin).\n"
                            "    Please re-authenticate in your terminal:\n"
                            "      gcloud auth login && gcloud auth application-default login",
                            file=sys.stderr,
                            flush=True,
                        )
                if input_text and is_mutating:
                    cmd_targets_secret = any(
                        tok.lower() in ("secret", "secrets")
                        or tok.lower().startswith(("secret/", "secrets/"))
                        for tok in cmd
                    )
                    safe_in = _redact_obj_for_logging(input_text, force_secret=cmd_targets_secret)
                    pretty_in = obj_to_pretty_yaml(safe_in).rstrip()
                    print(
                        f"\n--- Object YAML that caused the issue ({' '.join(cmd)}) ---\n"
                        f"{pretty_in}\n---",
                        file=sys.stderr,
                        flush=True,
                    )
            if check:
                raise subprocess.CalledProcessError(proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr)
        return proc

    def kwok_kubectl(
        self,
        args: list[str],
        input_text: str | None = None,
        check: bool = True,
        timeout: float = 120.0,
        stream_output: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        cmd = ["kubectl", f"--kubeconfig={self.kubeconfig_path}", *args]
        return self._run_kubectl(
            cmd,
            input_text=input_text,
            check=check,
            timeout=timeout,
            stream_output=stream_output,
        )

    def host_kubectl(
        self,
        args: list[str],
        input_text: str | None = None,
        check: bool = True,
        timeout: float = 300.0,
        stream_output: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        cmd = ["kubectl", *args]
        return self._run_kubectl(
            cmd,
            input_text=input_text,
            check=check,
            timeout=timeout,
            stream_output=stream_output,
        )

    def wait_for_crds(
        self,
        required_crds: tuple[str, ...] | set[str] = REQUIRED_KWOK_CRDS,
        timeout_sec: float = 120.0,
    ) -> None:
        req_set = set(required_crds)
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            st, data = self.api_request("GET", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions")
            if st == 200 and data:
                items = json.loads(data.decode("utf-8")).get("items", [])
                established = set()
                for item in items:
                    name = item.get("metadata", {}).get("name", "")
                    conds = {
                        c.get("type"): c.get("status")
                        for c in (item.get("status", {}) or {}).get("conditions", []) or []
                    }
                    if conds.get("Established") == "True":
                        established.add(name)
                if req_set.issubset(established):
                    return
            time.sleep(1.0)
        raise RuntimeError(f"Timed out waiting for CRDs to be Established: {sorted(req_set)}")

    def apply_kwok_stages(self) -> None:
        import yaml  # type: ignore

        stages_yaml = (DEPLOY_DIR / "base" / "manifests" / "kwok-stages.yaml").read_text(encoding="utf-8")
        stage_docs = [d for d in yaml.safe_load_all(stages_yaml) if isinstance(d, dict)]
        self.apply_manifests_parallel(stage_docs, max_workers=8)

    def ensure_kueue_webhook_namespace_exclusions(
        self,
        excluded_namespaces: tuple[str, ...] | list[str] = (DEFAULT_INFRA_PODS_NAMESPACE,),
    ) -> None:
        """Ensure Kueue mutating/validating webhooks explicitly exclude excluded_namespaces and kueue.x-k8s.io/exclude=true."""
        targets = (
            ("MutatingWebhookConfiguration", "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/kueue-mutating-webhook-configuration"),
            ("ValidatingWebhookConfiguration", "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/kueue-validating-webhook-configuration"),
        )
        for kind, get_path in targets:
            st, raw = self.api_request("GET", get_path)
            if st != 200 or not raw:
                continue
            obj = json.loads(raw.decode("utf-8", errors="replace"))
            changed = False
            for wh in obj.get("webhooks") or []:
                ns_sel = wh.get("namespaceSelector")
                if not isinstance(ns_sel, dict):
                    continue
                exprs = ns_sel.setdefault("matchExpressions", [])
                name_expr = None
                excl_label_expr = None
                for ex in exprs:
                    if ex.get("key") == "kubernetes.io/metadata.name" and ex.get("operator") == "NotIn":
                        name_expr = ex
                    elif ex.get("key") == "kueue.x-k8s.io/exclude" and ex.get("operator") == "NotIn":
                        excl_label_expr = ex
                if name_expr is not None:
                    vals = list(name_expr.get("values") or [])
                    for ns_name in excluded_namespaces:
                        if ns_name and ns_name not in vals:
                            vals.append(ns_name)
                            changed = True
                    name_expr["values"] = vals
                if excl_label_expr is None:
                    exprs.append(
                        {
                            "key": "kueue.x-k8s.io/exclude",
                            "operator": "NotIn",
                            "values": ["true"],
                        }
                    )
                    changed = True
                if kind == "MutatingWebhookConfiguration" and wh.get("name") == "mpod.kb.io":
                    obj_sel = wh.setdefault("objectSelector", {})
                    obj_exprs = obj_sel.setdefault("matchExpressions", [])
                    if not any(
                        ex.get("key") == "kueue-optimizer.gke.io/initial-pod" and ex.get("operator") == "NotIn"
                        for ex in obj_exprs
                    ):
                        obj_exprs.append(
                            {
                                "key": "kueue-optimizer.gke.io/initial-pod",
                                "operator": "NotIn",
                                "values": ["true"],
                            }
                        )
                        changed = True
            if changed:
                patch_doc = {
                    "apiVersion": "admissionregistration.k8s.io/v1",
                    "kind": kind,
                    "metadata": {"name": obj["metadata"]["name"]},
                    "webhooks": obj.get("webhooks") or [],
                }
                self.ssa_apply_doc(patch_doc)

    def clear_workload_namespace(self, delete_sample_cq: bool = True) -> None:
        ns = self.workload_namespace
        self.api_delete(f"/apis/jobset.x-k8s.io/v1alpha2/namespaces/{ns}/jobsets")
        self.api_delete(f"/apis/apps/v1/namespaces/{ns}/deployments")
        self.api_delete(f"/apis/apps/v1/namespaces/{ns}/statefulsets")
        self.api_delete(f"/apis/apps/v1/namespaces/{ns}/replicasets")
        self.api_delete(f"/apis/batch/v1/namespaces/{ns}/jobs")
        self.api_delete(f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns}/workloads")
        self.api_delete(f"/api/v1/namespaces/{ns}/pods")
        if delete_sample_cq:
            self.api_delete("/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cluster-queue")

    def sync_kwok_nodes(
        self,
        nodes: list[dict[str, Any]],
        remove_stale: bool = True,
        timeout_sec: float = 180.0,
    ) -> None:
        """Apply simulated KWOK nodes concurrently, remove stale nodes, and wait until healthy nodes are Ready."""
        # Inspect existing nodes up front so SSA preserves immutable spec.podCIDR/podCIDRs on existing
        # nodes (Kubernetes rejects both changing a non-empty podCIDR and clearing SSA-owned podCIDRs
        # with HTTP 422).
        existing_nodes_by_name: dict[str, dict[str, Any]] = {}
        try:
            st_pre, raw_pre = self.api_request("GET", "/api/v1/nodes")
            if st_pre == 200 and raw_pre:
                for ex_it in (json.loads(raw_pre.decode("utf-8", errors="replace")) or {}).get("items") or []:
                    if isinstance(ex_it, dict):
                        ex_name = str(((ex_it.get("metadata") or {}).get("name")) or "")
                        if ex_name:
                            existing_nodes_by_name[ex_name] = ex_it
        except Exception:
            existing_nodes_by_name = {}

        nodes_by_name: dict[str, dict[str, Any]] = {}
        unhealthy_t0_names: set[str] = set()
        prepared_nodes: list[dict[str, Any]] = []
        for raw_nd in nodes:
            nd = dict(raw_nd)
            meta = dict(nd.get("metadata") or {})
            nd["metadata"] = meta
            nname = meta["name"]
            ann = meta.get("annotations") or {}
            spec_raw = nd.get("spec")
            spec_blk: dict[str, Any] | None = dict(spec_raw) if isinstance(spec_raw, dict) else None

            existing_nd = existing_nodes_by_name.get(nname)
            if existing_nd is not None:
                ex_spec = existing_nd.get("spec") or {}
                ex_cidr = ex_spec.get("podCIDR")
                ex_cidrs = ex_spec.get("podCIDRs")
                if ex_cidr or ex_cidrs:
                    if spec_blk is None:
                        spec_blk = {}
                    if ex_cidr:
                        spec_blk["podCIDR"] = ex_cidr
                    else:
                        spec_blk.pop("podCIDR", None)
                    if ex_cidrs:
                        spec_blk["podCIDRs"] = list(ex_cidrs)
                    else:
                        spec_blk.pop("podCIDRs", None)

            if str(ann.get("kueue-optimizer.gke.io/node-failed") or "").lower() == "true":
                unhealthy_t0_names.add(nname)
                if spec_blk is None:
                    spec_blk = {}
                taints = list(spec_blk.get("taints") or [])
                if not any(isinstance(t, dict) and t.get("key") == "node.kubernetes.io/not-ready" for t in taints):
                    taints.append({"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"})
                spec_blk["taints"] = taints

            if spec_blk is not None:
                if spec_blk:
                    nd["spec"] = spec_blk
                else:
                    nd.pop("spec", None)

            nodes_by_name[nname] = nd
            prepared_nodes.append(nd)

        healthy_t0_names = set(nodes_by_name.keys()) - unhealthy_t0_names

        t_start = time.monotonic()
        self.apply_manifests_parallel(prepared_nodes, max_workers=24)
        elapsed = time.monotonic() - t_start
        if len(prepared_nodes) > 20:
            print(
                f"    Applied {len(prepared_nodes)} KWOK nodes in {elapsed:.1f}s "
                f"({len(healthy_t0_names)} healthy, {len(unhealthy_t0_names)} NotReady at t0). Waiting for nodes...",
                flush=True,
            )

        def _stale_res_keys(actual: dict[str, Any], expected: dict[str, Any]) -> tuple[str, ...]:
            return tuple(sorted(k for k in actual if k not in expected and k != "ephemeral-storage"))

        # Immediately stamp Ready=False + full allocatable/capacity onto t0 NotReady nodes (skipped by node-initialize).
        if unhealthy_t0_names:
            now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

            def _stamp_unhealthy(u_name: str) -> None:
                u_doc = nodes_by_name[u_name]
                u_st = u_doc.get("status") or {}
                exp_alloc = dict(u_st.get("allocatable") or {})
                exp_cap = dict(u_st.get("capacity") or exp_alloc)
                ex_nd = existing_nodes_by_name.get(u_name) or {}
                ex_st = ex_nd.get("status") or {}
                alloc_patch: dict[str, Any] = dict(exp_alloc)
                for sk in _stale_res_keys(ex_st.get("allocatable") or {}, exp_alloc):
                    alloc_patch[sk] = None
                cap_patch: dict[str, Any] = dict(exp_cap)
                for sk in _stale_res_keys(ex_st.get("capacity") or {}, exp_cap):
                    cap_patch[sk] = None
                status_patch = {
                    "status": {
                        "allocatable": alloc_patch,
                        "capacity": cap_patch,
                        "nodeInfo": u_st.get("nodeInfo") or {},
                        "phase": "Running",
                        "conditions": [
                            {
                                "type": "Ready",
                                "status": "False",
                                "reason": "KubeletNotReady",
                                "message": "Node was NotReady at scenario start (t0)",
                                "lastHeartbeatTime": now_iso,
                                "lastTransitionTime": now_iso,
                            }
                        ],
                    }
                }
                patch_path = f"/api/v1/nodes/{u_name}/status"
                st_patch, raw_patch = self.api_request(
                    "PATCH",
                    patch_path,
                    body=json.dumps(status_patch).encode("utf-8"),
                    headers={"Content-Type": "application/merge-patch+json"},
                )
                if st_patch < 200 or st_patch >= 300:
                    raise RuntimeError(
                        self._format_k8s_api_error("MERGE PATCH", patch_path, st_patch, raw_patch, obj=status_patch)
                    )

            sorted_unhealthy = sorted(unhealthy_t0_names)
            if len(sorted_unhealthy) == 1:
                _stamp_unhealthy(sorted_unhealthy[0])
            else:
                pool = self._get_executor()
                for fut in as_completed([pool.submit(_stamp_unhealthy, u_name) for u_name in sorted_unhealthy]):
                    fut.result()

        stale_deleted = not remove_stale
        deadline = time.monotonic() + timeout_sec
        nodes_needing_status_patch: list[tuple[dict[str, Any], tuple[str, ...], tuple[str, ...]]] = []
        while time.monotonic() < deadline:
            st, raw = self.api_request("GET", "/api/v1/nodes")
            if st == 200 and raw:
                items = json.loads(raw.decode("utf-8")).get("items", [])
                if not stale_deleted:
                    stale_items = [
                        it
                        for it in items
                        if (
                            (it.get("metadata", {}).get("labels") or {}).get("type") == "kwok"
                            or (it.get("metadata", {}).get("annotations") or {}).get("kwok.x-k8s.io/node") == "fake"
                        )
                        and it["metadata"]["name"] not in nodes_by_name
                    ]
                    if len(stale_items) == 1:
                        sname = stale_items[0]["metadata"]["name"]
                        self.api_delete(f"/api/v1/nodes/{sname}", obj=stale_items[0])
                    elif stale_items:
                        pool = self._get_executor()
                        futs = [
                            pool.submit(self.api_delete, f"/api/v1/nodes/{s_it['metadata']['name']}", obj=s_it)
                            for s_it in stale_items
                        ]
                        for fut in as_completed(futs):
                            fut.result()
                    stale_deleted = True

                ready_healthy_count = 0
                present_unhealthy_count = 0
                nodes_needing_status_patch.clear()
                for it in items:
                    nname = it.get("metadata", {}).get("name", "")
                    if nname not in nodes_by_name:
                        continue
                    st_obj = it.get("status", {}) or {}
                    conds = {c.get("type"): c.get("status") for c in (st_obj.get("conditions") or [])}
                    expected_st = nodes_by_name[nname].get("status") or {}
                    expected_alloc = expected_st.get("allocatable") or {}
                    expected_cap = expected_st.get("capacity") or expected_alloc
                    alloc = st_obj.get("allocatable") or {}
                    cap = st_obj.get("capacity") or {}
                    stale_alloc = _stale_res_keys(alloc, expected_alloc)
                    stale_cap = _stale_res_keys(cap, expected_cap) if cap else ()
                    needs_status_patch = (
                        bool(stale_alloc)
                        or bool(stale_cap)
                        or any(str(alloc.get(k)) != str(v) for k, v in expected_alloc.items())
                        or (bool(cap) and any(str(cap.get(k)) != str(v) for k, v in expected_cap.items()))
                    )
                    if nname in unhealthy_t0_names:
                        if conds.get("Ready") == "False":
                            present_unhealthy_count += 1
                            if needs_status_patch:
                                nodes_needing_status_patch.append((nodes_by_name[nname], stale_alloc, stale_cap))
                    elif conds.get("Ready") == "True":
                        ready_healthy_count += 1
                        if needs_status_patch:
                            nodes_needing_status_patch.append((nodes_by_name[nname], stale_alloc, stale_cap))

                if ready_healthy_count >= len(healthy_t0_names) and present_unhealthy_count >= len(unhealthy_t0_names):
                    break
            time.sleep(0.5)
        else:
            raise RuntimeError(
                f"Timed out waiting for {len(healthy_t0_names)} healthy KWOK node(s) to become Ready "
                f"(and {len(unhealthy_t0_names)} t0-NotReady node(s) to sync)"
            )

        if nodes_needing_status_patch:
            pool = self._get_executor()
            futs = [
                pool.submit(
                    self.ssa_apply_node_status,
                    nd,
                    stale_alloc_keys=s_alloc,
                    stale_cap_keys=s_cap,
                )
                for nd, s_alloc, s_cap in nodes_needing_status_patch
            ]
            for fut in as_completed(futs):
                fut.result()

    def apply_and_wait_queues(
        self,
        queue_docs: list[dict[str, Any]],
        timeout_sec: float = 60.0,
    ) -> None:
        """Apply prerequisite resources and queues, then wait until all ClusterQueues & LocalQueues are Active."""
        cq_names = {d["metadata"]["name"] for d in queue_docs if d.get("kind") == "ClusterQueue"}
        lq_keys = {
            (
                str((d.get("metadata") or {}).get("namespace") or self.workload_namespace or "default"),
                str((d.get("metadata") or {}).get("name") or ""),
            )
            for d in queue_docs
            if d.get("kind") == "LocalQueue" and (d.get("metadata") or {}).get("name")
        }

        ns_docs = [d for d in queue_docs if d.get("kind") == "Namespace"]
        prereq_docs = [d for d in queue_docs if d.get("kind") not in ("Namespace", "ClusterQueue", "LocalQueue")]
        cq_lq_docs = [d for d in queue_docs if d.get("kind") in ("ClusterQueue", "LocalQueue")]
        # Apply Namespaces before any namespaced prerequisites so namespaced objects never race namespace creation.
        if ns_docs:
            self.apply_manifests_parallel(ns_docs, max_workers=16)
        if prereq_docs:
            self.apply_manifests_parallel(prereq_docs, max_workers=16)
        if cq_lq_docs:
            self.apply_manifests_parallel(cq_lq_docs, max_workers=16)

        if not cq_names and not lq_keys:
            return

        last_cq_items: dict[str, dict[str, Any]] = {}
        last_lq_items: dict[tuple[str, str], dict[str, Any]] = {}
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            st_cq, raw_cq = self.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/clusterqueues")
            st_lq, raw_lq = self.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/localqueues")
            if st_cq == 200 and st_lq == 200 and raw_cq and raw_lq:
                cq_list = json.loads(raw_cq.decode("utf-8")).get("items", [])
                lq_list = json.loads(raw_lq.decode("utf-8")).get("items", [])
                last_cq_items = {str((it.get("metadata") or {}).get("name") or ""): it for it in cq_list}
                last_lq_items = {
                    (
                        str((it.get("metadata") or {}).get("namespace") or "default"),
                        str((it.get("metadata") or {}).get("name") or ""),
                    ): it
                    for it in lq_list
                }
                active_cqs = {
                    name
                    for name, it in last_cq_items.items()
                    if any(
                        c.get("type") == "Active" and c.get("status") == "True"
                        for c in (it.get("status", {}) or {}).get("conditions") or []
                    )
                }
                active_lqs = {
                    key
                    for key, it in last_lq_items.items()
                    if any(
                        c.get("type") == "Active" and c.get("status") == "True"
                        for c in (it.get("status", {}) or {}).get("conditions") or []
                    )
                }
                if cq_names.issubset(active_cqs) and lq_keys.issubset(active_lqs):
                    return
            time.sleep(0.5)

        def _active_diag(obj: dict[str, Any] | None) -> str:
            if obj is None:
                return "missing"
            for c in ((obj.get("status") or {}).get("conditions") or []):
                if isinstance(c, dict) and c.get("type") == "Active":
                    reason = str(c.get("reason") or "")
                    msg = str(c.get("message") or "")
                    return f"status={c.get('status')}, reason={reason}" + (f", message={msg}" if msg else "")
            return "Active condition not yet reported"

        diag_parts: list[str] = []
        for cq_n in sorted(cq_names):
            obj = last_cq_items.get(cq_n)
            if not (
                obj
                and any(
                    c.get("type") == "Active" and c.get("status") == "True"
                    for c in ((obj.get("status") or {}).get("conditions") or [])
                )
            ):
                diag_parts.append(f"ClusterQueue/{cq_n}: {_active_diag(obj)}")
        for lq_ns, lq_n in sorted(lq_keys):
            obj = last_lq_items.get((lq_ns, lq_n))
            if not (
                obj
                and any(
                    c.get("type") == "Active" and c.get("status") == "True"
                    for c in ((obj.get("status") or {}).get("conditions") or [])
                )
            ):
                diag_parts.append(f"LocalQueue/{lq_ns}/{lq_n}: {_active_diag(obj)}")
        suffix = f" ({'; '.join(diag_parts)})" if diag_parts else ""
        raise RuntimeError(f"Timed out waiting for ClusterQueues and LocalQueues to become Active{suffix}")

    def capture_cluster_saturation_snapshot(
        self,
        eval_epoch: float | None = None,
        *,
        fast_fail: bool = False,
        timeout: float = 15.0,
    ) -> dict[str, Any] | None:
        """Capture exact Node capacities, Kueue Workloads, and Pod phases at test end (before scrape wait)."""
        try:
            if not fast_fail:
                self.ensure_kwok_connection()
            req_kwargs: dict[str, Any] = (
                {"max_attempts": 1, "timeout": timeout, "allow_reconnect": False}
                if fast_fail
                else {}
            )
            snapshot: dict[str, Any] = {
                "capturedAtEpoch": float(eval_epoch if eval_epoch is not None else time.time()),
                "nodes": [],
                "workloads": [],
                "pods": [],
            }
            st_n, raw_n = self.api_request("GET", "/api/v1/nodes", **req_kwargs)
            if st_n != 200 or not raw_n:
                return None
            snapshot["nodes"] = (json.loads(raw_n.decode("utf-8")) or {}).get("items") or []

            st_w, raw_w = self.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/workloads", **req_kwargs)
            if st_w != 200 or not raw_w:
                st_w, raw_w = self.api_request("GET", "/apis/kueue.x-k8s.io/v1beta1/workloads", **req_kwargs)
            if st_w != 200 or not raw_w:
                return None
            snapshot["workloads"] = (json.loads(raw_w.decode("utf-8")) or {}).get("items") or []

            retired_wls: dict[tuple[str, str], dict[str, Any]] = getattr(self, "_retired_serving_workloads", None) or {}
            if retired_wls:
                merged_wls: list[dict[str, Any]] = []
                replaced_keys: set[tuple[str, str]] = set()
                for w in snapshot["workloads"]:
                    if not isinstance(w, dict):
                        continue
                    wk = (
                        str(((w.get("metadata") or {}).get("namespace")) or "default"),
                        str(((w.get("metadata") or {}).get("name")) or ""),
                    )
                    if wk in retired_wls:
                        w_conds = ((w.get("status") or {}).get("conditions")) or []
                        is_pre_gc_owner_gone = any(
                            isinstance(c, dict)
                            and c.get("type") == "Finished"
                            and c.get("status") == "True"
                            and c.get("reason") == "OwnerNotFound"
                            for c in w_conds
                        )
                        if is_pre_gc_owner_gone:
                            merged_wls.append(retired_wls[wk])
                            replaced_keys.add(wk)
                            continue
                        replaced_keys.add(wk)
                    merged_wls.append(w)
                for rw_key in sorted(retired_wls.keys()):
                    if rw_key not in replaced_keys:
                        merged_wls.append(retired_wls[rw_key])
                snapshot["workloads"] = merged_wls

            st_p, raw_p = self.api_request("GET", "/api/v1/pods", **req_kwargs)
            if st_p != 200 or not raw_p:
                return None
            snapshot["pods"] = (json.loads(raw_p.decode("utf-8")) or {}).get("items") or []

            node_timeline = getattr(self, "_node_capacity_timeline", None) or []
            if len(node_timeline) > 1:
                snapshot["nodeCapacityTimeline"] = [dict(entry) for entry in node_timeline]

            return snapshot
        except Exception:
            return None
