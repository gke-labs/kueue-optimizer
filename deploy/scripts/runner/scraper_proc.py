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

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import secrets
import signal
import subprocess
import time
from typing import IO

SCRAPER_OUTPUT_FILES: tuple[str, ...] = ("infra.json", "workflows.json", "execution-time.json", "scraper.log")
HASH_SALT_ENV = "KUEUE_OPTIMIZER_HASH_SALT"


@dataclass
class ClusterScraper:
    """One running `cluster-scraper` subprocess and the files it writes."""

    output_dir: Path
    proc: subprocess.Popen[str]
    log_fh: IO[str]


def resolve_scraper_binary(raw_path: str | Path) -> Path:
    """Return the resolved `cluster-scraper` binary path, failing with build instructions when it is missing."""
    scraper_bin = Path(raw_path).resolve()
    if not scraper_bin.is_file():
        raise RuntimeError(f"cluster-scraper binary not found at {scraper_bin}; build it with 'make scraper-build'")
    return scraper_bin


def shared_hash_salt_env(base_env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a child environment in which several scrapers emit matching `--hash-names` digests.

    An operator-provided `KUEUE_OPTIMIZER_HASH_SALT` is kept. Otherwise a random salt is generated for this
    run only; it lives in the child process environment and is never written to disk or logs, so hashed
    names cannot be recovered by a dictionary attack or correlated across runs.
    """
    env = dict(os.environ if base_env is None else base_env)
    if not env.get(HASH_SALT_ENV):
        env[HASH_SALT_ENV] = secrets.token_hex(32)
    return env


def start_cluster_scraper(
    scraper_bin: Path,
    kubeconfig_path: str | Path,
    output_dir: Path,
    *,
    interval_sec: float | str,
    hash_names: bool,
    cluster_name: str = "",
    env: Mapping[str, str] | None = None,
) -> ClusterScraper:
    """Clear stale trace files in `output_dir` and start one `cluster-scraper` writing into it."""
    output_dir.mkdir(parents=True, exist_ok=True)
    for stale_name in SCRAPER_OUTPUT_FILES:
        (output_dir / stale_name).unlink(missing_ok=True)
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
    if hash_names:
        cmd.append("--hash-names")
    log_fh = (output_dir / "scraper.log").open("w", encoding="utf-8")
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            text=True,
            env=dict(env) if env is not None else None,
        )
    except BaseException:
        log_fh.close()
        raise
    return ClusterScraper(output_dir=output_dir, proc=proc, log_fh=log_fh)


def wait_for_scraper_t0_barrier(
    scrape_dir: Path,
    proc: subprocess.Popen[str],
    *,
    expected_nodes: int,
    expected_cqs: int,
    expected_multikueue_clusters: int = 0,
    timeout_sec: float = 45.0,
) -> None:
    """Wait until cluster-scraper completes its initial t0 List+ScrapeOnce sync before replay starts."""
    infra_path = scrape_dir / "infra.json"
    expected_hits = (
        ('"kind":"Node"', expected_nodes),
        ('"kind":"ClusterQueue"', expected_cqs),
        ('"kind":"MultiKueueCluster"', expected_multikueue_clusters),
    )
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(
                f"cluster-scraper exited prematurely with code {proc.returncode}; inspect {scrape_dir / 'scraper.log'}"
            )
        if infra_path.is_file():
            try:
                text = infra_path.read_text(encoding="utf-8")
            except OSError:
                text = ""
            # ScrapeOnce writes Nodes first and RuntimeClasses/ClusterQueues/Pods before flushing logs at t0.
            if all(text.count(marker) >= expected for marker, expected in expected_hits):
                # Give watch goroutines 0.25s to open Watch streams after ScrapeOnce finishes.
                time.sleep(0.25)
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
    if settle_sec > 0:
        time.sleep(settle_sec)
    for scraper in targets:
        if scraper.proc.poll() is None:
            scraper.proc.send_signal(signal.SIGTERM)
    for scraper in targets:
        try:
            if scraper.proc.poll() is None:
                scraper.proc.wait(timeout=grace_sec)
        except subprocess.TimeoutExpired:
            scraper.proc.kill()
            scraper.proc.wait(timeout=5.0)
        finally:
            scraper.log_fh.close()
