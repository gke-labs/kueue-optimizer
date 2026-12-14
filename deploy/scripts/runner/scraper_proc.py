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

"""Start, synchronize, and stop `cluster-scraper` subprocesses attached to chambers at replay t0."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import tempfile
import time
from typing import IO

SCRAPER_OUTPUT_FILES: tuple[str, ...] = ("infra.json", "workflows.json", "execution-time.json", "scraper.log")
HASH_SALT_ENV = "KUEUE_OPTIMIZER_HASH_SALT"
READY_FILE_ENV = "KUEUE_OPTIMIZER_READY_FILE"
MIN_HASH_SALT_LEN = 16


@dataclass
class ClusterScraper:
    """One running `cluster-scraper` subprocess and the files it writes."""

    output_dir: Path
    proc: subprocess.Popen[str]
    log_fh: IO[str]
    ready_file: Path | None = None


def resolve_scraper_binary(raw_path: str | Path) -> Path:
    """Return the resolved `cluster-scraper` binary path, failing with build instructions when it is missing."""
    scraper_bin = Path(raw_path).resolve()
    if not scraper_bin.is_file():
        raise RuntimeError(f"cluster-scraper binary not found at {scraper_bin}; build it with 'make scraper-build'")
    return scraper_bin


def validate_hash_salt_env(env: Mapping[str, str] | None = None) -> str | None:
    """Validate optional `KUEUE_OPTIMIZER_HASH_SALT`, requiring >= 16 non-whitespace characters when set."""
    src = os.environ if env is None else env
    raw = src.get(HASH_SALT_ENV)
    if raw is None:
        return None
    stripped = str(raw).strip()
    if not stripped:
        return None
    if len(stripped) < MIN_HASH_SALT_LEN:
        raise ValueError(
            f"{HASH_SALT_ENV} must be at least {MIN_HASH_SALT_LEN} non-whitespace characters "
            f"(got {len(stripped)}; e.g. openssl rand -hex 32)"
        )
    return stripped


def shared_hash_salt_env(
    base_env: Mapping[str, str] | None = None,
    *,
    enforce_min_length: bool = False,
) -> dict[str, str]:
    """Return a child environment in which several scrapers emit matching `--hash-names` digests.

    An operator-provided non-empty `KUEUE_OPTIMIZER_HASH_SALT` is stripped and kept (validated against
    `MIN_HASH_SALT_LEN` when `enforce_min_length=True` and unconditionally by `start_cluster_scraper`).
    Whitespace-only or missing salts are replaced with a fresh random per-run salt so `cluster-scraper`
    never crashes post-deploy.
    """
    env = dict(os.environ if base_env is None else base_env)
    stripped_salt = str(env.get(HASH_SALT_ENV) or "").strip()
    if stripped_salt and enforce_min_length and len(stripped_salt) < MIN_HASH_SALT_LEN:
        raise ValueError(
            f"{HASH_SALT_ENV} must be at least {MIN_HASH_SALT_LEN} non-whitespace characters "
            f"(got {len(stripped_salt)}; e.g. openssl rand -hex 32)"
        )
    env[HASH_SALT_ENV] = stripped_salt if stripped_salt else secrets.token_hex(32)
    return env


def resolve_and_validate_dictionary_path(dictionary_file: str | Path, output_dir: Path) -> Path:
    """Resolve `dictionary_file` relative to cwd and ensure it does not reside inside `output_dir`."""
    raw = str(dictionary_file).strip()
    if not raw:
        raise ValueError("dictionary_file must not be empty")
    dict_path = Path(raw).resolve()
    out_resolved = output_dir.resolve()
    if dict_path.is_relative_to(out_resolved):
        raise ValueError(
            f"--scrape-dictionary-file ({dict_path}) must not reside inside --scrape-output-dir ({out_resolved})"
        )
    if dict_path.is_dir():
        raise ValueError(
            f"--scrape-dictionary-file ({dict_path}) must be a file path, not an existing directory"
        )
    return dict_path


def multikueue_cluster_dictionary_path(base_dictionary: str | Path, cluster_key: str) -> Path:
    """Derive a per-cluster dictionary path next to `base_dictionary` (resolved relative to cwd)."""
    raw_base = str(base_dictionary).strip()
    if not raw_base:
        raise ValueError("base_dictionary must not be empty")
    clean_key = str(cluster_key).strip()
    if not clean_key:
        raise ValueError("cluster_key must not be empty")
    resolved = Path(raw_base).resolve()
    return resolved.with_name(f"{resolved.stem}.{clean_key}{resolved.suffix}")


def start_cluster_scraper(
    scraper_bin: Path,
    kubeconfig_path: str | Path,
    output_dir: Path,
    *,
    interval_sec: float | str,
    hash_names: bool = False,
    full_anonymization: bool = False,
    hash_all_labels: bool = False,
    hash_label_keys: bool = False,
    allow_plain_labels: Sequence[str] = (),
    dictionary_file: str | Path | None = None,
    cluster_name: str = "",
    env: Mapping[str, str] | None = None,
) -> ClusterScraper:
    """Clear stale trace files in `output_dir` and start one `cluster-scraper` writing into it."""
    raw_allow = list(allow_plain_labels)
    allow_entries = [str(entry).strip() for entry in raw_allow if str(entry).strip()]
    allowlist_requested = bool(hash_all_labels or hash_label_keys or raw_allow)
    if allowlist_requested and not (hash_names or full_anonymization):
        raise ValueError(
            "--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys "
            "require --scrape-hash-names or --scrape-full-anonymization"
        )
    dict_path: Path | None = None
    if dictionary_file is not None and str(dictionary_file).strip():
        if not (hash_names or full_anonymization):
            raise ValueError("--scrape-dictionary-file requires --scrape-hash-names or --scrape-full-anonymization")
        dict_path = resolve_and_validate_dictionary_path(dictionary_file, output_dir)

    output_dir.mkdir(parents=True, exist_ok=True)
    for stale_name in SCRAPER_OUTPUT_FILES:
        (output_dir / stale_name).unlink(missing_ok=True)
    if dict_path is not None:
        dict_path.parent.mkdir(parents=True, exist_ok=True)
        dict_path.unlink(missing_ok=True)
    cmd = [
        str(scraper_bin),
        "--kubeconfig",
        str(kubeconfig_path),
        "--output-dir",
        str(output_dir),
        "--interval",
        str(interval_sec),
        "--qps",
        "500",
        "--burst",
        "1000",
    ]
    if cluster_name:
        cmd.extend(["--cluster-name", cluster_name])
    if full_anonymization:
        cmd.append("--full-anonymization")
    elif hash_names:
        cmd.append("--hash-names")
    if hash_all_labels or (raw_allow and not allow_entries and not hash_label_keys):
        cmd.append("--hash-all-labels")
    if hash_label_keys:
        cmd.append("--hash-label-keys")
    for entry in allow_entries:
        cmd.extend(["--allow-plain-labels", entry])
    if dict_path is not None:
        cmd.extend(["--dictionary-file", str(dict_path)])
    ready_fd, ready_raw = tempfile.mkstemp(
        prefix="kueue-optimizer-scraper-ready-",
        suffix=".ready",
        dir=tempfile.gettempdir(),
    )
    os.close(ready_fd)
    ready_file = Path(ready_raw)
    child_env = dict(os.environ if env is None else env)
    if HASH_SALT_ENV in child_env:
        stripped_salt = str(child_env.get(HASH_SALT_ENV) or "").strip()
        if stripped_salt:
            if (hash_names or full_anonymization) and len(stripped_salt) < MIN_HASH_SALT_LEN:
                ready_file.unlink(missing_ok=True)
                raise ValueError(
                    f"{HASH_SALT_ENV} must be at least {MIN_HASH_SALT_LEN} non-whitespace characters "
                    f"(got {len(stripped_salt)}; e.g. openssl rand -hex 32)"
                )
            child_env[HASH_SALT_ENV] = stripped_salt
        else:
            child_env.pop(HASH_SALT_ENV, None)
    child_env[READY_FILE_ENV] = str(ready_file)
    log_fh: IO[str] | None = None
    try:
        log_fh = (output_dir / "scraper.log").open("w", encoding="utf-8")
        proc = subprocess.Popen(
            cmd,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            text=True,
            env=child_env,
        )
    except BaseException:
        if log_fh is not None:
            try:
                log_fh.close()
            except OSError:
                pass
        ready_file.unlink(missing_ok=True)
        raise
    return ClusterScraper(output_dir=output_dir, proc=proc, log_fh=log_fh, ready_file=ready_file)


def _is_ready_file_populated(ready_file: Path | None) -> bool:
    if ready_file is None:
        return False
    try:
        return ready_file.is_file() and ready_file.stat().st_size > 0
    except OSError:
        return False


def wait_for_scraper_t0_barrier(
    scrape_dir: Path,
    proc: subprocess.Popen[str],
    *,
    expected_nodes: int,
    expected_cqs: int,
    expected_multikueue_clusters: int = 0,
    ready_file: Path | None = None,
    timeout_sec: float = 45.0,
) -> None:
    """Wait until cluster-scraper completes its initial t0 List+ScrapeOnce sync before replay starts.

    Prefers the explicit post-sync/post-watch ready marker file (`KUEUE_OPTIMIZER_READY_FILE`) when
    provided and populated by `cluster-scraper`, falling back to incremental JSONL parsing of `infra.json`
    (`eventType == "New"` or minimal omitted-eventType fixtures) for compatibility with older binaries.
    """
    infra_path = scrape_dir / "infra.json"
    expected_by_kind = {
        "Node": max(0, int(expected_nodes)),
        "ClusterQueue": max(0, int(expected_cqs)),
        "MultiKueueCluster": max(0, int(expected_multikueue_clusters)),
    }
    all_zero_expected = all(v == 0 for v in expected_by_kind.values())
    counts: dict[str, int] = {k: 0 for k in expected_by_kind}
    total_events = 0
    file_offset = 0
    last_growth_mono = time.monotonic()
    # When `ready_file` is provided, wait strictly longer than Go cluster-scraper's 5.0s watch-open
    # readyTimer so slow watchers finish opening and write the ready marker before legacy JSONL fallback trips.
    jsonl_fallback_quiescence_sec = 7.5

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(
                f"cluster-scraper exited prematurely with code {proc.returncode}; inspect {scrape_dir / 'scraper.log'}"
            )
        if _is_ready_file_populated(ready_file):
            return
        if infra_path.is_file():
            try:
                cur_size = infra_path.stat().st_size
                if cur_size < file_offset:
                    file_offset = 0
                    counts = {k: 0 for k in expected_by_kind}
                    total_events = 0
                if cur_size > file_offset:
                    last_growth_mono = time.monotonic()
                    with infra_path.open("rb") as fh:
                        fh.seek(file_offset)
                        raw_chunk = fh.read()
                    consumed = 0
                    for raw_line in raw_chunk.splitlines(keepends=True):
                        line_txt = raw_line.decode("utf-8", errors="replace").strip()
                        if not line_txt:
                            consumed += len(raw_line)
                            continue
                        try:
                            ev = json.loads(line_txt)
                        except json.JSONDecodeError:
                            if raw_line.endswith((b"\n", b"\r")):
                                # Malformed completed line; advance past it so we never stall forever.
                                consumed += len(raw_line)
                                continue
                            # Incomplete trailing line still being flushed; retry on next poll.
                            break
                        consumed += len(raw_line)
                        if not isinstance(ev, dict):
                            continue
                        ev_type = ev.get("eventType")
                        if ev_type not in (None, "", "New"):
                            continue
                        total_events += 1
                        payload = ev.get("payload")
                        if isinstance(payload, dict):
                            kind = str(payload.get("kind") or "")
                            if kind in counts:
                                counts[kind] += 1
                    file_offset += consumed
            except OSError:
                pass

            if (not all_zero_expected or total_events > 0) and all(
                counts[k] >= expected for k, expected in expected_by_kind.items()
            ):
                if ready_file is None:
                    # Direct JSONL fallback (e.g. unit tests without a ready marker file).
                    time.sleep(0.25)
                    return
                if (time.monotonic() - last_growth_mono) >= jsonl_fallback_quiescence_sec:
                    # Legacy binary that never populates `KUEUE_OPTIMIZER_READY_FILE`: infra.json
                    # has satisfied all expected counts and stayed quiescent after ScrapeOnce.
                    return
        time.sleep(0.1)
    raise RuntimeError(f"Timed out after {timeout_sec:.0f}s waiting for cluster-scraper t0 barrier in {scrape_dir}")


def stop_cluster_scrapers(
    scrapers: Iterable[ClusterScraper],
    *,
    settle_sec: float = 0.0,
    grace_sec: float = 15.0,
) -> None:
    """Send SIGTERM to every scraper so it flushes its traces, escalating to SIGKILL after `grace_sec`.

    `settle_sec` delays the signal so watch streams can deliver the final Succeeded/Finished events.
    """
    targets = list(scrapers)
    if not targets:
        return

    needs_kill: list[ClusterScraper] = []
    pending_system_exit: SystemExit | None = None
    try:
        if settle_sec > 0:
            try:
                time.sleep(settle_sec)
            except KeyboardInterrupt:
                pass
            except SystemExit as exc:
                pending_system_exit = exc
        for scraper in targets:
            try:
                if scraper.proc.poll() is None:
                    scraper.proc.send_signal(signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass

        deadline = time.monotonic() + max(0.0, grace_sec)
        for scraper in targets:
            while scraper.proc.poll() is None:
                remaining = max(0.0, deadline - time.monotonic())
                try:
                    scraper.proc.wait(timeout=remaining)
                    break
                except SystemExit as exc:
                    if pending_system_exit is None:
                        # Defer first SIGTERM/SIGHUP SystemExit so scrapers finish flushing traces within grace_sec.
                        pending_system_exit = exc
                        continue
                    # Second termination signal collapses remaining grace and escalates to SIGKILL.
                    deadline = time.monotonic()
                    needs_kill.append(scraper)
                    break
                except KeyboardInterrupt:
                    # Double Ctrl-C collapses remaining grace time and escalates all remaining scrapers immediately.
                    deadline = time.monotonic()
                    needs_kill.append(scraper)
                    break
                except (subprocess.TimeoutExpired, OSError):
                    needs_kill.append(scraper)
                    break
        if pending_system_exit is not None:
            raise pending_system_exit
    except BaseException:
        # Ensure any scrapers that were not yet awaited are escalated before unwinding.
        for scraper in targets:
            if scraper not in needs_kill and scraper.proc.poll() is None:
                needs_kill.append(scraper)
        raise
    finally:
        # Parallel SIGKILL escalation + single shared reap deadline (O(5s) total instead of O(N*5s)).
        killed: list[ClusterScraper] = []
        reap_system_exit: SystemExit | None = None
        try:
            for scraper in needs_kill:
                try:
                    if scraper.proc.poll() is None:
                        scraper.proc.kill()
                        killed.append(scraper)
                except (ProcessLookupError, OSError):
                    pass
            if killed:
                kill_deadline = time.monotonic() + 5.0
                for scraper in killed:
                    remaining = max(0.0, kill_deadline - time.monotonic())
                    try:
                        scraper.proc.wait(timeout=remaining)
                    except SystemExit as exc:
                        if reap_system_exit is None:
                            reap_system_exit = exc
                        kill_deadline = time.monotonic()
                    except (subprocess.TimeoutExpired, KeyboardInterrupt, OSError):
                        kill_deadline = time.monotonic()
        finally:
            for scraper in targets:
                try:
                    scraper.log_fh.close()
                except OSError:
                    pass
                ready_file = getattr(scraper, "ready_file", None)
                if ready_file is not None:
                    try:
                        ready_file.unlink(missing_ok=True)
                    except OSError:
                        pass
        if reap_system_exit is not None and pending_system_exit is None:
            raise reap_system_exit


def check_scraper_exit_codes(scrapers: Iterable[ClusterScraper]) -> None:
    """Raise RuntimeError if any stopped `cluster-scraper` process exited with a non-zero exit code."""
    failures: list[str] = []
    for scraper in scrapers:
        rc = scraper.proc.poll()
        if not isinstance(rc, int) or isinstance(rc, bool) or rc == 0:
            continue
        log_path = scraper.output_dir / "scraper.log"
        detail = ""
        try:
            if log_path.is_file():
                lines = [
                    ln.strip()
                    for ln in log_path.read_text(encoding="utf-8", errors="replace").splitlines()
                    if ln.strip()
                ]
                for ln in reversed(lines):
                    low = ln.lower()
                    if "terminated with error" in low or "error" in low:
                        detail = f" ({ln})"
                        break
                if not detail and lines:
                    detail = f" ({lines[-1]})"
        except OSError:
            pass
        failures.append(f"cluster-scraper ({scraper.output_dir}) exited with code {rc}{detail}; inspect {log_path}")
    if failures:
        raise RuntimeError("; ".join(failures))
