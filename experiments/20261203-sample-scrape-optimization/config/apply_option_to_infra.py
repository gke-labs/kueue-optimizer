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

"""Merge a staged option or arm's YAML manifests onto testscenarios/sample-scrape/infra.json.

Produces a standalone infra.json suitable for `deploy/scripts/testrunner.py --infra-file`.
Objects are keyed by `(kind, namespace, name)` (with `namespace == ""` for cluster-scoped
objects) so namespaced overrides never collide across namespaces. Fails with exit code 1 if
any override document does not match an object in the base infra.json.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import yaml


def _obj_key(doc: dict) -> tuple[str, str, str]:
    md = doc.get("metadata") or {}
    return (doc["kind"], md.get("namespace") or "", md.get("name") or "")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-infra", type=Path, required=True, help="Path to baseline infra.json")
    parser.add_argument("--option-dir", type=Path, required=True, help="Path to option or arm YAML directory")
    parser.add_argument("--output", type=Path, required=True, help="Destination infra.json path")
    args = parser.parse_args()

    overrides: dict[tuple[str, str, str], dict] = {}
    config_override: dict | None = None
    yaml_files = sorted(args.option_dir.glob("*.yaml"))
    if not yaml_files:
        print(f"ERROR: no *.yaml files found in {args.option_dir}", file=sys.stderr)
        sys.exit(1)

    for yml in yaml_files:
        for doc in yaml.safe_load_all(yml.read_text(encoding="utf-8")):
            if not doc:
                continue
            kind = doc["kind"]
            if kind == "Configuration":
                if config_override is not None:
                    print(f"ERROR: duplicate Configuration override in {yml}", file=sys.stderr)
                    sys.exit(1)
                config_override = doc
            else:
                key = _obj_key(doc)
                if key in overrides:
                    print(f"ERROR: duplicate override for {key} in {yml}", file=sys.stderr)
                    sys.exit(1)
                overrides[key] = doc

    matched_keys: set[tuple[str, str, str]] = set()
    matched_config = False
    out_lines: list[str] = []
    for line in args.base_infra.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        ev = json.loads(line)
        payload = ev["payload"]
        kind = payload["kind"]
        if kind == "Configuration" and config_override is not None:
            ev["payload"] = config_override
            matched_config = True
        else:
            key = _obj_key(payload)
            if key in overrides:
                replacement = json.loads(json.dumps(overrides[key]))
                if "uid" in (payload.get("metadata") or {}):
                    replacement.setdefault("metadata", {})["uid"] = payload["metadata"]["uid"]
                ev["payload"] = replacement
                matched_keys.add(key)
        out_lines.append(json.dumps(ev, separators=(",", ":")))

    unmatched: list[str] = []
    if config_override is not None and not matched_config:
        unmatched.append("Configuration")
    for key in sorted(set(overrides.keys()) - matched_keys):
        kind, ns, name = key
        unmatched.append(f"{kind}/{ns}/{name}" if ns else f"{kind}/{name}")
    if unmatched:
        print(
            f"ERROR: {len(unmatched)} override object(s) in {args.option_dir} did not match "
            f"any entry in {args.base_infra}: {', '.join(unmatched)}",
            file=sys.stderr,
        )
        sys.exit(1)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
    print(f"Wrote {args.output} ({len(out_lines)} events) from {args.option_dir}")


if __name__ == "__main__":
    main()
