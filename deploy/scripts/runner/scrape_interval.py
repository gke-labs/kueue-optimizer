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

from runner.loader import ScenarioBundle

# A replay whose trace is at most this long after time compression is scraped every
# SHORT_RUN_SCRAPE_INTERVAL unless --scrape-interval / PROMETHEUS_SCRAPE_INTERVAL says otherwise.
SHORT_RUN_MAX_PLANNED_SEC = 120.0
SHORT_RUN_SCRAPE_INTERVAL = "2s"

SCRAPE_INTERVAL_FLAG = "--scrape-interval"
SCRAPE_INTERVAL_ENV = "PROMETHEUS_SCRAPE_INTERVAL"


def planned_active_raw_span_sec(bundle: ScenarioBundle) -> float:
    """Raw trace seconds from the replay start to the last workload completion recorded in the trace."""
    idx = bundle.exec_index
    if idx.last_event_epoch is not None:
        return max(0.0, idx.last_event_epoch - bundle.effective_start_epoch)
    return max(
        (w.raw_offset_sec + w.execution_duration_sec for w in bundle.scheduled_workflows),
        default=0.0,
    )


def planned_replay_seconds(bundle: ScenarioBundle, speedup: float, max_run_seconds: float | None) -> float:
    """Planned wall-clock length of the replay: the compressed trace span, capped by --duration when set.

    Queueing can make the real run longer than the trace span, so this is a lower bound.
    """
    planned = planned_active_raw_span_sec(bundle) / speedup
    if max_run_seconds is not None and max_run_seconds > 0:
        planned = min(planned, max_run_seconds) if planned > 0 else max_run_seconds
    return planned


def scrape_interval_explicitly_set(argv: Sequence[str], environ: Mapping[str, str]) -> bool:
    """True when the caller chose a scrape interval through the CLI flag or the environment."""
    if str(environ.get(SCRAPE_INTERVAL_ENV) or "").strip():
        return True
    return any(a == SCRAPE_INTERVAL_FLAG or a.startswith(f"{SCRAPE_INTERVAL_FLAG}=") for a in argv)


def default_scrape_interval(planned_replay_sec: float, chamber_default: str) -> str:
    """Scrape interval used when the caller did not choose one."""
    if 0.0 < planned_replay_sec <= SHORT_RUN_MAX_PLANNED_SEC:
        return SHORT_RUN_SCRAPE_INTERVAL
    return chamber_default
