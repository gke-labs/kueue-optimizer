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

"""Merge a staged option's YAML manifests onto testscenarios/sample-scrape/infra.json.

Produces a standalone infra.json suitable for `deploy/scripts/testrunner.py --infra-file`.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import yaml


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-infra", type=Path, required=True, help="Path to baseline infra.json")
    parser.add_argument("--option-dir", type=Path, required=True, help="Path to artifacts/option-<N>-<slug>/")
    parser.add_argument("--output", type=Path, required=True, help="Destination infra.json path")
    args = parser.parse_args()

    overrides: dict[tuple[str, str], dict] = {}
    config_override: dict | None = None
    for yml in sorted(args.option_dir.glob("*.yaml")):
        for doc in yaml.safe_load_all(yml.read_text(encoding="utf-8")):
            if not doc:
                continue
            kind = doc["kind"]
            if kind == "Configuration":
                config_override = doc
            else:
                overrides[(kind, doc["metadata"]["name"])] = doc

    out_lines: list[str] = []
    for line in args.base_infra.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        ev = json.loads(line)
        payload = ev["payload"]
        kind = payload["kind"]
        if kind == "Configuration" and config_override is not None:
            ev["payload"] = config_override
        elif (kind, payload.get("metadata", {}).get("name", "")) in overrides:
            replacement = json.loads(json.dumps(overrides[(kind, payload["metadata"]["name"])]))
            if "uid" in payload.get("metadata", {}):
                replacement.setdefault("metadata", {})["uid"] = payload["metadata"]["uid"]
            ev["payload"] = replacement
        out_lines.append(json.dumps(ev, separators=(",", ":")))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
    print(f"Wrote {args.output} ({len(out_lines)} events) from {args.option_dir}")


if __name__ == "__main__":
    main()
