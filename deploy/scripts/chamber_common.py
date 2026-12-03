#!/usr/bin/env python3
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

"""Backwards-compatible re-export facade and Makefile CLI entrypoint for the `chamber` package.

Used by:
  - Makefile (`render`, `apply`, `delete`, `local-kubeconfig`)
  - deploy/scripts/testrunner.py
  - deploy/scripts/chamber_registry.py
  - deploy/scripts/demo.py
  - deploy/scripts/test_*.py

`kueue_metrics_report.py`, `generate_scenario_readme.py`, and the `metrics`, `runner`, and `scenario_readme`
packages import the `chamber` sub-modules directly.
"""

from __future__ import annotations

import argparse
import subprocess
import sys

import chamber
from chamber import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_CHAMBER_NAMESPACE,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_RESOURCE_PROFILE,
    DEFAULT_SCRAPE_INTERVAL,
    VALID_RESOURCE_PROFILES,
    ChamberManager,
    env_bool,
    env_int,
    env_str,
    termination_signal_handlers,
)

# Auto-drive the legacy chamber_common facade directly from chamber.__all__ so exports never drift.
__all__ = list(chamber.__all__)
for _export_name in __all__:
    globals()[_export_name] = getattr(chamber, _export_name)


def _cli_main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Makefile targets (render, apply, delete, local-kubeconfig)."""
    parser = argparse.ArgumentParser(
        description="Chamber PKI & Kustomize staging utility (generates PKI ad-hoc or picks from cluster)."
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    for cmd_name in ("render", "apply"):
        p = sub.add_parser(cmd_name)
        p.add_argument("--namespace", default=env_str("NAMESPACE", DEFAULT_CHAMBER_NAMESPACE))
        p.add_argument("--port", type=int, default=env_int("LOCAL_APISERVER_PORT", DEFAULT_APISERVER_PORT))
        p.add_argument("--registry-port", type=int, default=None)
        p.add_argument(
            "--registry-memory-limit",
            default=env_str("REGISTRY_MEMORY_LIMIT", DEFAULT_REGISTRY_MEMORY_LIMIT),
        )
        p.add_argument(
            "--resource-profile",
            type=str.lower,
            choices=VALID_RESOURCE_PROFILES,
            default=env_str("CHAMBER_RESOURCE_PROFILE", DEFAULT_RESOURCE_PROFILE),
        )
        p.add_argument("--scrape-interval", default=env_str("PROMETHEUS_SCRAPE_INTERVAL", DEFAULT_SCRAPE_INTERVAL))
        p.add_argument("--with-sample-queues", action="store_true", default=False)
        p.add_argument("--adhoc-only", action="store_true", default=False)
        p.add_argument(
            "--fair-sharing",
            dest="fair_sharing",
            action=argparse.BooleanOptionalAction,
            default=env_bool("FAIR_SHARING", True),
        )

    p_del = sub.add_parser("delete", aliases=["cleanup"])
    p_del.add_argument("--namespace", default=env_str("NAMESPACE", DEFAULT_CHAMBER_NAMESPACE))

    p_kc = sub.add_parser("local-kubeconfig")
    p_kc.add_argument("--namespace", default=env_str("NAMESPACE", DEFAULT_CHAMBER_NAMESPACE))
    p_kc.add_argument("--port", type=int, default=env_int("LOCAL_APISERVER_PORT", DEFAULT_APISERVER_PORT))
    p_kc.add_argument("--out", default=None)

    args = parser.parse_args(argv)

    with termination_signal_handlers():
        if args.cmd in ("delete", "cleanup"):
            mgr = ChamberManager(chamber_namespace=args.namespace)
            mgr.cleanup_chamber()
            return 0

        if args.cmd == "local-kubeconfig":
            mgr = ChamberManager(
                chamber_namespace=args.namespace,
                apiserver_port=args.port,
                kubeconfig_out=args.out,
            )
            try:
                kc_path = mgr.write_local_kubeconfig(prefer_cluster=True)
                print(
                    f"Wrote {kc_path} (PKI source: {mgr._pki_source}, server: https://127.0.0.1:{args.port})"
                )
            finally:
                mgr.close()
            return 0

        mgr = ChamberManager(
            chamber_namespace=args.namespace,
            apiserver_port=args.port,
            registry_port=args.registry_port,
            registry_memory_limit=args.registry_memory_limit,
            resource_profile=args.resource_profile,
            scrape_interval=args.scrape_interval,
            enable_fair_sharing=args.fair_sharing,
        )
        try:
            if args.cmd == "apply":
                mgr._ensure_namespace_safe_for_apply(record_creation=False)
            base_dst = mgr.prepare_tmp_deploy_dir(
                initial_nodes=None,
                include_overlays=args.with_sample_queues,
                prefer_cluster_pki=not args.adhoc_only,
                check_cluster_ports=args.cmd == "apply" or not args.adhoc_only,
            )
            target_k_dir = base_dst.parent if args.with_sample_queues else base_dst
            if args.cmd == "render":
                res = subprocess.run(
                    ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(target_k_dir)],
                    check=True,
                    text=True,
                    capture_output=True,
                )
                sys.stdout.write(res.stdout)
            elif args.cmd == "apply":
                mgr._ensure_namespace_safe_for_apply(record_creation=True)
                mgr.host_kubectl(
                    ["apply", "--server-side", "--force-conflicts", "-k", str(target_k_dir)],
                    stream_output=True,
                )
        finally:
            mgr.close()
        return 0


if __name__ == "__main__":
    try:
        sys.exit(_cli_main())
    except BrokenPipeError:
        sys.exit(0)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
