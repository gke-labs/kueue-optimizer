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

"""Per-chamber in-memory OCI registry NodePort allocation, staging, push/build, and GC helpers."""

from __future__ import annotations

import errno
import json
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any
import urllib.request

from chamber.constants import DEPLOY_DIR, NODEPORT_MAX, NODEPORT_MIN
from chamber.manifests import patch_namespace_manifest
from chamber.parsers import (
    DockerUnavailableError,
    docker_image_exists_locally,
    ensure_docker_available,
    parse_image_ref,
)


def _is_localhost_port_open(port: int, timeout: float = 0.25) -> bool:
    """Return True if localhost:<port> (IPv4 127.0.0.1 or IPv6 ::1) is currently bound/listening."""
    port_int = int(port)
    probe_hosts: list[tuple[int, str]] = [(socket.AF_INET, "127.0.0.1")]
    if socket.has_ipv6:
        probe_hosts.append((socket.AF_INET6, "::1"))

    # 1. Active connect probe reliably detects listeners on 127.0.0.1, 0.0.0.0, ::1, or ::.
    for _family, host in probe_hosts:
        try:
            with socket.create_connection((host, port_int), timeout=timeout):
                return True
        except OSError:
            pass

    # 2. Bind probe with SO_REUSEADDR so residual TIME_WAIT sockets from a just-closed
    # port-forward do not false-positive as in-use, while active listeners were already
    # caught by Step 1 across 127.0.0.1, 0.0.0.0, ::1, and ::.
    for family, host in probe_hosts:
        sock: socket.socket | None = None
        try:
            sock = socket.socket(family, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6 and hasattr(socket, "IPV6_V6ONLY"):
                try:
                    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                except OSError:
                    pass
            sock.bind((host, port_int))
        except OSError as exc:
            if exc.errno in (errno.EADDRINUSE, errno.EACCES):
                return True
        finally:
            if sock is not None:
                sock.close()
    return False


def _wait_localhost_port_free(port: int, wait_sec: float = 1.5) -> bool:
    deadline = time.monotonic() + max(0.0, wait_sec)
    while True:
        if not _is_localhost_port_open(port, timeout=0.2):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.1)


def _remove_ephemeral_docker_tag(image_ref: str) -> None:
    """Best-effort cleanup of ephemeral localhost:<port>/... Docker tags created during chamber push/build."""
    if not image_ref:
        return
    try:
        subprocess.run(
            ["docker", "rmi", image_ref],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=30.0,
        )
    except (FileNotFoundError, subprocess.SubprocessError, OSError):
        pass


class ChamberRegistryMixin:
    """Mixin providing per-chamber in-memory kwok-registry staging, image push/build, and GC."""

    def _resolve_cluster_registry_port(self, check_cluster: bool = True) -> int:
        """Resolve per-chamber NodePort, reusing existing Service/kwok-registry port or avoiding collisions."""
        if not check_cluster:
            return self.registry_port
        try:
            proc = self.host_kubectl(["get", "svc", "-A", "-o", "json"], check=False, timeout=15.0)
            if proc.returncode != 0 or not proc.stdout:
                err_msg = (proc.stderr or "").strip()
                if err_msg:
                    print(
                        f"WARN: Could not list host cluster Services to check NodePort collisions "
                        f"(keeping registry port {self.registry_port}): {err_msg.splitlines()[0]}",
                        file=sys.stderr,
                        flush=True,
                    )
                return self.registry_port
            data = json.loads(proc.stdout)
        except Exception as exc:
            print(
                f"WARN: Failed to inspect host cluster Services for NodePort collisions "
                f"(keeping registry port {self.registry_port}): {exc}",
                file=sys.stderr,
                flush=True,
            )
            return self.registry_port

        other_used_nodeports: dict[int, str] = {}
        for item in data.get("items") or []:
            meta = item.get("metadata") or {}
            ns = str(meta.get("namespace") or "")
            name = str(meta.get("name") or "")
            for p in (item.get("spec") or {}).get("ports") or []:
                np = p.get("nodePort")
                if not np or isinstance(np, bool):
                    continue
                np_int = int(np)
                if ns == self.chamber_namespace and name == "kwok-registry":
                    self.registry_port = np_int
                    self._registry_port_resolved = True
                    return np_int
                other_used_nodeports[np_int] = f"{ns}/{name}"

        if self.registry_port not in other_used_nodeports:
            self._registry_port_resolved = True
            return self.registry_port

        if self._explicit_registry_port is not None:
            holder = other_used_nodeports[self.registry_port]
            raise RuntimeError(
                f"Requested --registry-port {self.registry_port} is already allocated by Service '{holder}'. "
                f"Choose an unused NodePort in {NODEPORT_MIN}..{NODEPORT_MAX} or tear down that chamber first."
            )

        prev_port = self.registry_port
        holder = other_used_nodeports[prev_port]
        for offset in range(1, NODEPORT_MAX - NODEPORT_MIN + 1):
            cand = NODEPORT_MIN + ((prev_port - NODEPORT_MIN + offset) % (NODEPORT_MAX - NODEPORT_MIN + 1))
            if cand not in other_used_nodeports:
                self.registry_port = cand
                self._registry_port_resolved = True
                print(
                    f"    Note: NodePort {prev_port} is in use by '{holder}'; "
                    f"selected free per-chamber registry NodePort {cand} for '{self.chamber_namespace}'.",
                    file=sys.stderr,
                    flush=True,
                )
                return cand
        raise RuntimeError(f"No free Kubernetes NodePorts available in {NODEPORT_MIN}..{NODEPORT_MAX}.")

    def stage_registry_only(self, timeout_sec: float = 180.0) -> str:
        """Deploy Namespace + per-chamber in-memory kwok-registry before full chamber rollout and wait until ready."""
        self._ensure_namespace_safe_for_apply(record_creation=False)
        self._resolve_cluster_registry_port(check_cluster=not getattr(self, "_registry_port_resolved", False))
        stage_dir = Path(tempfile.mkdtemp(prefix="kueue-optimizer-registry-stage-"))
        try:
            shutil.copy2(DEPLOY_DIR / "base" / "namespace.yaml", stage_dir / "namespace.yaml")
            shutil.copy2(DEPLOY_DIR / "base" / "registry.yaml", stage_dir / "registry.yaml")
            patch_namespace_manifest(stage_dir / "namespace.yaml", self.chamber_namespace)
            self._patch_registry_manifest(stage_dir, self.registry_port, self.registry_memory_limit)
            self._patch_chamber_resource_profile(stage_dir, self.resource_profile)
            (stage_dir / "kustomization.yaml").write_text(
                f"apiVersion: kustomize.config.k8s.io/v1beta1\n"
                f"kind: Kustomization\n"
                f"namespace: {self.chamber_namespace}\n"
                f"resources:\n"
                f"- namespace.yaml\n"
                f"- registry.yaml\n",
                encoding="utf-8",
            )
            print(
                f"==> Staging per-chamber in-memory image registry in '{self.chamber_namespace}' "
                f"(NodePort {self.registry_port}, memory limit {self.registry_memory_limit})...",
                flush=True,
            )
            self._ensure_namespace_safe_for_apply(record_creation=True)
            self.host_kubectl(
                ["apply", "--server-side", "--force-conflicts", "-k", str(stage_dir)],
                stream_output=True,
            )
            self._wait_rollout_status(
                "deployment/kwok-registry",
                timeout_sec=timeout_sec,
                kubectl_timeout_padding=20.0,
            )
        finally:
            shutil.rmtree(stage_dir, ignore_errors=True)
        return self.ensure_registry_connection(timeout_sec=60.0)

    def _probe_registry_ready(self, port: int | None = None, timeout: float = 1.5) -> bool:
        target_port = int(port if port is not None else self.registry_port)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(f"http://127.0.0.1:{target_port}/v2/", timeout=timeout) as resp:
                resp.read()
                return 200 <= resp.status < 300
        except Exception:
            return False

    def ensure_registry_connection(self, timeout_sec: float = 45.0) -> str:
        """Ensure local port-forward 127.0.0.1:<registry_port> -> svc/kwok-registry:5000 is active."""
        self._resolve_cluster_registry_port(check_cluster=not getattr(self, "_registry_port_resolved", False))
        with self._pf_lock:
            # Never reuse an unverified localhost listener owned by another chamber/process.
            if (
                self._registry_pf_proc is not None
                and self._registry_pf_proc.poll() is None
                and getattr(self, "_registry_pf_port", None) == self.registry_port
                and self._probe_registry_ready(self.registry_port, timeout=1.5)
            ):
                return f"localhost:{self.registry_port}"

            if self._registry_pf_proc is not None:
                self._terminate_and_reap_proc(self._registry_pf_proc)
                self._registry_pf_proc = None
                self._registry_pf_port = None

            self._pkill_chamber_port_forward("kwok-registry", f"{self.registry_port}:5000")

            if not _wait_localhost_port_free(self.registry_port, wait_sec=1.5):
                raise RuntimeError(
                    f"Local port 127.0.0.1:{self.registry_port} is already in use by another process/chamber; "
                    f"refusing to connect to an unverified registry for namespace '{self.chamber_namespace}'."
                )

            deadline = time.monotonic() + timeout_sec
            last_stderr = ""
            while time.monotonic() < deadline:
                rem = deadline - time.monotonic()
                proc, bound_port, attempt_stderr = self._spawn_and_probe_port_forward(
                    service="kwok-registry",
                    requested_port=self.registry_port,
                    target_port=5000,
                    probe_fn=lambda p: self._probe_registry_ready(p, timeout=1.5),
                    probe_attempts=10,
                    probe_step_sec=0.3,
                    probe_deadline=deadline,
                    bind_timeout_sec=min(10.0, max(0.5, rem)),
                    popen_fn=subprocess.Popen,
                    sleep_fn=time.sleep,
                    monotonic_fn=time.monotonic,
                )
                if proc is not None:
                    self._registry_pf_proc = proc
                    self._registry_pf_port = bound_port
                    return f"localhost:{self.registry_port}"
                if attempt_stderr:
                    last_stderr = attempt_stderr
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.5)

        err_detail = f": {last_stderr}" if last_stderr else ""
        raise RuntimeError(
            f"Timed out waiting to connect to per-chamber registry svc/kwok-registry in namespace "
            f"'{self.chamber_namespace}' on localhost:{self.registry_port}{err_detail}"
        )

    def fetch_registry_manifest_digest(self, repo: str, tag: str) -> str:
        """Query the per-chamber OCI registry HTTP API for Docker-Content-Digest of <repo>:<tag>."""
        self.ensure_registry_connection(timeout_sec=30.0)
        accept = ", ".join(
            [
                "application/vnd.oci.image.index.v1+json",
                "application/vnd.oci.image.manifest.v1+json",
                "application/vnd.docker.distribution.manifest.list.v2+json",
                "application/vnd.docker.distribution.manifest.v2+json",
            ]
        )
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.registry_port}/v2/{repo}/manifests/{tag}",
            method="HEAD",
            headers={"Accept": accept},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=10.0) as resp:
            digest = resp.headers.get("Docker-Content-Digest") or ""
            return digest.strip()

    def _ensure_registry_staged_or_connected(self, stage_if_needed: bool = True) -> None:
        """Ensure kwok-registry is deployed (when stage_if_needed=True) and local port-forward is connected."""
        if stage_if_needed:
            proc_check = self.host_kubectl(
                ["-n", self.chamber_namespace, "get", "deployment/kwok-registry"],
                check=False,
                timeout=15.0,
            )
            if proc_check.returncode != 0:
                self.stage_registry_only()
                return
        self.ensure_registry_connection()

    def push_image_to_chamber_registry(
        self,
        source_image: str,
        repo: str = "kueue",
        tag: str | None = None,
        stage_if_needed: bool = True,
    ) -> tuple[str, str]:
        """Tag and push a local Docker image into this chamber's in-memory registry.

        Returns (pullable_tag_ref, manifest_sha256_digest), e.g.:
          ('localhost:30500/kueue:adhoc', 'sha256:...')
        """
        src_ref = source_image.strip()
        ensure_docker_available(f"push local image '{src_ref}'")
        if not docker_image_exists_locally(src_ref):
            raise RuntimeError(
                f"Local Docker image '{src_ref}' was not found; build or pull it locally before pushing "
                f"to chamber '{self.chamber_namespace}'."
            )
        self._ensure_registry_staged_or_connected(stage_if_needed=stage_if_needed)

        _, _, parsed_qual = parse_image_ref(source_image)
        if tag:
            clean_tag = re.sub(r"[^A-Za-z0-9_.-]+", "-", tag.strip()).strip(".-") or "adhoc"
        elif parsed_qual and not parsed_qual.startswith("sha256:"):
            clean_tag = re.sub(r"[^A-Za-z0-9_.-]+", "-", parsed_qual).strip(".-") or "adhoc"
        else:
            clean_tag = "adhoc"

        clean_repo = repo.strip("/ ") or "kueue"
        target_ref = f"localhost:{self.registry_port}/{clean_repo}:{clean_tag}"
        tagged_local = False
        try:
            if source_image.strip() != target_ref:
                subprocess.run(["docker", "tag", source_image.strip(), target_ref], check=True, timeout=60.0)
                tagged_local = True

            print(
                f"==> Pushing '{source_image}' -> per-chamber in-memory registry '{target_ref}' "
                f"(namespace '{self.chamber_namespace}')...",
                flush=True,
            )
            subprocess.run(["docker", "push", target_ref], check=True, timeout=300.0)
        except FileNotFoundError as exc:
            raise DockerUnavailableError(
                f"Docker CLI ('docker') is required to push local image '{source_image}' to '{target_ref}'."
            ) from exc
        finally:
            if tagged_local:
                _remove_ephemeral_docker_tag(target_ref)
        digest = ""
        try:
            digest = self.fetch_registry_manifest_digest(clean_repo, clean_tag)
        except Exception:
            digest = ""
        digest_note = f" ({digest})" if digest else ""
        print(f"    Stored in chamber RAM registry: {target_ref}{digest_note}", flush=True)
        return target_ref, digest

    def build_and_push_kueue_image(
        self,
        kueue_src_dir: Path | str,
        tag: str = "adhoc",
        dockerfile: str | None = None,
        build_args: list[str] | None = None,
        stage_if_needed: bool = True,
    ) -> tuple[str, str]:
        """Build an ad-hoc Kueue image from source directory and push it into this chamber's in-memory registry."""
        src_path = Path(kueue_src_dir).resolve()
        if not src_path.is_dir():
            raise RuntimeError(f"Kueue build directory does not exist: {src_path}")

        ensure_docker_available(f"build Kueue from '{src_path}'")
        self._ensure_registry_staged_or_connected(stage_if_needed=stage_if_needed)

        clean_tag = re.sub(r"[^A-Za-z0-9_.-]+", "-", (tag or "adhoc").strip()).strip(".-") or "adhoc"
        local_tag = f"localhost:{self.registry_port}/kueue:{clean_tag}"
        cmd = ["docker", "build", "-t", local_tag]
        if dockerfile:
            cmd.extend(["-f", dockerfile])
        elif (src_path / "Dockerfile").is_file():
            cmd.extend(["-f", str(src_path / "Dockerfile")])
        for ba in build_args or ():
            cmd.extend(["--build-arg", ba])
        cmd.append(str(src_path))

        print(
            f"==> Building ad-hoc Kueue image from '{src_path}' -> '{local_tag}'...",
            flush=True,
        )
        built_local = False
        try:
            subprocess.run(cmd, check=True, timeout=900.0)
            built_local = True
            return self.push_image_to_chamber_registry(
                source_image=local_tag,
                repo="kueue",
                tag=clean_tag,
                stage_if_needed=False,
            )
        except FileNotFoundError as exc:
            raise DockerUnavailableError(
                f"Docker CLI ('docker') is required to build Kueue from '{src_path}'."
            ) from exc
        finally:
            if built_local:
                _remove_ephemeral_docker_tag(local_tag)

    def _check_if_kueue_image_is_local(self, raw_img: str, reg_host: str) -> bool:
        """Return True if raw_img exists in the local Docker daemon, failing fast for unqualified local refs."""
        try:
            return docker_image_exists_locally(raw_img)
        except DockerUnavailableError as exc:
            if not reg_host:
                hub_hint = f"docker.io/{raw_img}" if "/" in raw_img else "docker.io/myorg/kueue:v1"
                raise RuntimeError(
                    f"Cannot inspect or push local Kueue image '{raw_img}' because Docker is unavailable: {exc}. "
                    f"If this is a remote Docker Hub image, prefix it with 'docker.io/' (for example, '{hub_hint}')."
                ) from exc
            print(
                f"WARN: Skipping local Docker check for '{raw_img}' ({exc}); "
                "treating as a remote or already-pushed registry reference.",
                file=sys.stderr,
                flush=True,
            )
            return False

    def _prepare_adhoc_kueue_image_before_deploy(self) -> None:
        """If kueue_build_dir or a local Docker kueue_image is configured, stage registry & push before deploy."""
        if self.kueue_build_dir is not None and not getattr(self, "_skip_kueue_build", False):
            target_ref, digest = self.build_and_push_kueue_image(
                kueue_src_dir=self.kueue_build_dir,
                tag="adhoc",
                stage_if_needed=True,
            )
            self._resolved_kueue_image = f"{target_ref}@{digest}" if digest else target_ref
            return

        if not self.kueue_image:
            self._resolved_kueue_image = None
            return

        raw_img = self.kueue_image.strip()
        reg_host, repo_path, qual = parse_image_ref(raw_img)
        # If the image exists in the local workstation Docker daemon, push it into THIS chamber's in-memory registry
        # so every GKE worker node can pull it over loopback NodePort (localhost:<registry_port>/...).
        if self._check_if_kueue_image_is_local(raw_img, reg_host):
            leaf_repo = repo_path.split("/")[-1] if repo_path else "kueue"
            target_tag = qual if (qual and not qual.startswith("sha256:")) else "adhoc"
            target_ref, digest = self.push_image_to_chamber_registry(
                source_image=raw_img,
                repo=leaf_repo,
                tag=target_tag,
                stage_if_needed=True,
            )
            self._resolved_kueue_image = f"{target_ref}@{digest}" if digest else target_ref
            return

        # Otherwise treat as an already-pushed chamber registry reference or external remote registry image
        self._resolved_kueue_image = raw_img

    def _prepare_extension_images_before_deploy(self) -> dict[str, str]:
        """Stage local Docker images referenced by loaded extensions into the chamber's in-memory registry."""
        extensions = tuple(getattr(self, "extensions", ()) or ())
        if not extensions:
            return {}
        resolved: dict[str, str] = {}
        for ext in extensions:
            for doc in ext.host_docs:
                if doc.get("kind") != "Deployment":
                    continue
                dep_name = str((doc.get("metadata") or {}).get("name") or "")
                pod_spec = ((doc.get("spec") or {}).get("template") or {}).get("spec") or {}
                for key in ("containers", "initContainers"):
                    for ctr in pod_spec.get(key) or []:
                        if not isinstance(ctr, dict):
                            continue
                        raw_img = str(ctr.get("image") or "").strip()
                        if not raw_img or raw_img in resolved:
                            continue
                        ctr_name = str(ctr.get("name") or "")
                        pull_policy = str(ctr.get("imagePullPolicy") or "").strip()
                        was_overridden = (dep_name, ctr_name) in ext.overridden_containers
                        reg_host, repo_path, qual = parse_image_ref(raw_img)
                        should_check_local = (not reg_host) or pull_policy == "Never" or was_overridden
                        if not should_check_local:
                            continue
                        if self._check_if_kueue_image_is_local(raw_img, reg_host):
                            leaf_repo = repo_path.split("/")[-1] if repo_path else (ctr_name or dep_name or "ext")
                            target_tag = qual if (qual and not qual.startswith("sha256:")) else "adhoc"
                            target_ref, digest = self.push_image_to_chamber_registry(
                                source_image=raw_img,
                                repo=leaf_repo,
                                tag=target_tag,
                                stage_if_needed=True,
                            )
                            resolved[raw_img] = f"{target_ref}@{digest}" if digest else target_ref
                        else:
                            if pull_policy == "Never":
                                raise RuntimeError(
                                    f"Extension '{ext.name}' Deployment '{dep_name}' container '{ctr_name}' specifies "
                                    f"image '{raw_img}' with imagePullPolicy=Never, which was not found in local Docker."
                                )
                            resolved[raw_img] = raw_img
        return resolved

    def update_kueue_image(
        self,
        kueue_image: str,
        tag: str | None = None,
        timeout_sec: float = 180.0,
        push_if_local: bool = True,
    ) -> str:
        """Push (if local) and hot-swap deployment/kueue-controller-manager in a running chamber."""
        self.kueue_image = kueue_image.strip()
        reg_host, repo_path, qual = parse_image_ref(self.kueue_image)
        if push_if_local and self._check_if_kueue_image_is_local(self.kueue_image, reg_host):
            leaf_repo = repo_path.split("/")[-1] if repo_path else "kueue"
            target_tag = tag or (qual if (qual and not qual.startswith("sha256:")) else "adhoc")
            target_ref, digest = self.push_image_to_chamber_registry(
                source_image=self.kueue_image,
                repo=leaf_repo,
                tag=target_tag,
                stage_if_needed=True,
            )
            resolved = f"{target_ref}@{digest}" if digest else target_ref
        else:
            resolved = self.kueue_image

        self._resolved_kueue_image = resolved
        patch_json = json.dumps(
            {
                "spec": {
                    "template": {
                        "metadata": {
                            "annotations": {
                                "kueue-optimizer.gke.io/kueue-image-updated-at": f"{time.time():.6f}",
                            }
                        },
                        "spec": {
                            "containers": [
                                {
                                    "name": "manager",
                                    "image": resolved,
                                    "imagePullPolicy": "Always",
                                }
                            ]
                        },
                    }
                }
            }
        )
        print(
            f"==> Updating deployment/kueue-controller-manager in '{self.chamber_namespace}' -> {resolved}",
            flush=True,
        )
        self.host_kubectl(
            [
                "-n",
                self.chamber_namespace,
                "patch",
                "deployment",
                "kueue-controller-manager",
                "--type=strategic",
                "-p",
                patch_json,
            ],
            stream_output=True,
        )
        self._wait_rollout_status(
            "deployment/kueue-controller-manager",
            timeout_sec=timeout_sec,
            kubectl_timeout_padding=20.0,
        )
        return resolved

    def list_chamber_registry_images(self) -> list[dict[str, Any]]:
        """Return a list of {repository, tag, digest, image_ref} entries stored in this chamber's in-memory registry."""
        self.ensure_registry_connection(timeout_sec=30.0)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"http://127.0.0.1:{self.registry_port}/v2/_catalog", timeout=10.0) as resp:
            catalog = json.loads(resp.read().decode("utf-8"))
        repos = catalog.get("repositories") or []
        entries: list[dict[str, Any]] = []
        for repo in repos:
            try:
                with opener.open(f"http://127.0.0.1:{self.registry_port}/v2/{repo}/tags/list", timeout=10.0) as r_tags:
                    tags_data = json.loads(r_tags.read().decode("utf-8"))
                tags = tags_data.get("tags") or []
            except Exception:
                tags = []
            for t in sorted(tags):
                digest = ""
                try:
                    digest = self.fetch_registry_manifest_digest(repo, t)
                except Exception:
                    digest = ""
                entries.append(
                    {
                        "repository": repo,
                        "tag": t,
                        "digest": digest,
                        "image_ref": f"localhost:{self.registry_port}/{repo}:{t}",
                    }
                )
        return entries

    def get_chamber_registry_memory_usage(self) -> dict[str, Any]:
        """Inspect tmpfs (/var/lib/registry) memory utilization inside deployment/kwok-registry."""
        proc = self.host_kubectl(
            [
                "-n",
                self.chamber_namespace,
                "exec",
                "deployment/kwok-registry",
                "--",
                "df",
                "-k",
                "/var/lib/registry",
            ],
            check=False,
            timeout=15.0,
        )
        if proc.returncode != 0 or not proc.stdout:
            return {}
        lines = [ln.strip() for ln in proc.stdout.strip().splitlines() if ln.strip()]
        if len(lines) < 2:
            return {}
        parts = lines[-1].split()
        if len(parts) < 6:
            return {}
        try:
            total_kib = int(parts[1])
            used_kib = int(parts[2])
            avail_kib = int(parts[3])
            return {
                "filesystem": parts[0],
                "total_mib": round(total_kib / 1024.0, 2),
                "used_mib": round(used_kib / 1024.0, 2),
                "available_mib": round(avail_kib / 1024.0, 2),
                "use_percent": parts[4],
                "mountpoint": parts[5],
            }
        except Exception:
            return {}

    def garbage_collect_chamber_registry(self, delete_untagged: bool = True) -> str:
        """Run OCI registry garbage-collect inside deployment/kwok-registry to free tmpfs RAM."""
        args = [
            "-n",
            self.chamber_namespace,
            "exec",
            "deployment/kwok-registry",
            "--",
            "registry",
            "garbage-collect",
        ]
        if delete_untagged:
            args.append("--delete-untagged=true")
        args.append("/etc/docker/registry/config.yml")
        proc = self.host_kubectl(args, check=True, timeout=60.0)
        return (proc.stdout or "") + (proc.stderr or "")
