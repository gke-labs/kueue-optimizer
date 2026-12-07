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

"""Default Prometheus scrape interval of a replay, chosen from its planned length.

Section 5.1 is computed from Prometheus samples of Kueue's quota gauges. Between two scrapes the report
can only repeat the last sample, so a sample taken in the first seconds of a replay (after the queues
exist, before Kueue has published the first admissions) is held for one full scrape interval. With the
chamber default of `10s` that is up to a quarter of a `40s` replay; with `2s` it is at most `2s`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from chamber.parsers import normalize_scrape_interval as normalize_scrape_interval
from runner.loader import ScenarioBundle

# A replay whose trace is at most this long after time compression is scraped every
# SHORT_RUN_SCRAPE_INTERVAL unless --scrape-interval / PROMETHEUS_SCRAPE_INTERVAL says otherwise.
SHORT_RUN_MAX_PLANNED_SEC = 120.0
SHORT_RUN_SCRAPE_INTERVAL = "2s"

SCRAPE_INTERVAL_FLAG = "--scrape-interval"
SCRAPE_INTERVAL_ENV = "PROMETHEUS_SCRAPE_INTERVAL"


def planned_active_raw_span_sec(bundle: ScenarioBundle, *, speedup: float = 1.0) -> float:
    """Raw trace seconds from the replay start to the last recorded event or workload completion."""
    candidates: list[float] = [max(0.0, bundle.t_end_epoch - bundle.effective_start_epoch)]
    idx = bundle.exec_index
    if idx.last_event_epoch is not None:
        candidates.append(max(0.0, idx.last_event_epoch - bundle.effective_start_epoch))
    for w in bundle.scheduled_workflows:
        dur = 0.0 if w.object_kind == "Deployment" else max(0.0, float(w.execution_duration_sec))
        candidates.append(max(0.0, float(w.raw_offset_sec) + dur))
    for ev_list in (
        bundle.scheduled_infra_events,
        bundle.scheduled_workflow_updates,
        bundle.scheduled_workflow_deletions,
    ):
        for ev in ev_list:
            candidates.append(max(0.0, float(ev.raw_offset_sec)))
    eff_speedup = max(1e-6, float(speedup))
    for pod in getattr(bundle, "initial_pods", ()) or ():
        if not getattr(pod, "is_infinite", True):
            candidates.append(max(0.0, float(pod.remaining_duration_sec)) * eff_speedup)
    for iwl in getattr(bundle, "initial_workloads", ()) or ():
        for pod in getattr(iwl, "pods", ()) or ():
            if not getattr(pod, "is_infinite", True):
                candidates.append(max(0.0, float(pod.remaining_duration_sec)) * eff_speedup)
    return max(candidates, default=0.0)


def _clamp_planned_replay_seconds(raw_span_sec: float, speedup: float, max_run_seconds: float | None) -> float:
    planned = max(0.0, float(raw_span_sec)) / max(1e-6, float(speedup))
    if max_run_seconds is not None and max_run_seconds > 0:
        planned = min(planned, max_run_seconds) if planned > 0 else max_run_seconds
    return planned


def planned_replay_seconds(bundle: ScenarioBundle, speedup: float, max_run_seconds: float | None) -> float:
    """Planned wall-clock length of the replay: the compressed trace span, capped by --duration when set.

    Queueing can make the real run longer than the trace span, so this is a lower bound.
    """
    return _clamp_planned_replay_seconds(
        planned_active_raw_span_sec(bundle, speedup=speedup),
        speedup,
        max_run_seconds,
    )


def planned_multikueue_replay_seconds(
    bundles: Sequence[ScenarioBundle],
    speedup: float,
    max_run_seconds: float | None,
) -> float:
    """Planned wall-clock length of a MultiKueue replay across management and worker bundles."""
    raw_span = max((planned_active_raw_span_sec(b, speedup=speedup) for b in bundles), default=0.0)
    return _clamp_planned_replay_seconds(raw_span, speedup, max_run_seconds)


def scrape_interval_explicitly_set(argv: Sequence[str], environ: Mapping[str, str]) -> bool:
    """True when the caller chose a scrape interval through the CLI flag or the environment."""
    if str(environ.get(SCRAPE_INTERVAL_ENV) or "").strip():
        return True
    for a in argv:
        if a == "--":
            break
        if a == SCRAPE_INTERVAL_FLAG or a.startswith(f"{SCRAPE_INTERVAL_FLAG}="):
            return True
    return False


def default_scrape_interval(planned_replay_sec: float, chamber_default: str) -> str:
    """Scrape interval used when the caller did not choose one."""
    if 0.0 < planned_replay_sec <= SHORT_RUN_MAX_PLANNED_SEC:
        return SHORT_RUN_SCRAPE_INTERVAL
    return normalize_scrape_interval(chamber_default)
