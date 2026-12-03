"""Write the run record and drops table for a profile beside its skeletons.

Two files go into ``CF_CLOUDPATH``, named for the profile because profiles can share an
output directory (an ``.osy`` is keyed by root id, so later runs reuse earlier ones):

  _build.<profile>.json      which profile, datastack, materialization and skeleton version
                             the skeletons were made from, and how many roots were asked
                             for, written and dropped (by reason)
  _drops.<profile>.parquet   one row per task root with no ``.osy``: root_id, cell_id,
                             reason, detail

The hub's ``poe check`` reads ``_build.<skeleton_config>.json`` for each dataset, so every
pipeline sharing the directory checks against its own run.

``reason`` is read from the markers the workers left (``err: singlet``,
``blocked: server_error``, ``processing error`` for an ``*_error.json`` sidecar, joined
with "; " when a root has several) or is ``not attempted`` when there is none. ``detail``
names the error sidecar when there is one. ``cell_id`` comes from the profile's candidates
feather when ``build_tasks`` wrote one.

Both files start with an underscore, so the workers, ``check_progress`` and
``task.is_resolved`` ignore them. Safe to re-run: it rewrites both from the current listing.

Run it when a run is finished:  poe record_run -e <profile>      (add -- --dry-run to preview)
"""

import argparse
import io
import json
import os
import subprocess
from datetime import datetime

import pandas as pd
from cloudfiles import CloudFiles

from catacombs_task.paths import candidates_path, task_feather_path
from catacombs_task.task import OSSIFY_EXTENSION, marker_parts


def record_file(profile: str) -> str:
    return f"_build.{profile}.json"


def drops_file(profile: str) -> str:
    return f"_drops.{profile}.parquet"


NOT_ATTEMPTED = "not attempted"


def _commit() -> str | None:
    out = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    return out.stdout.strip() or None


def collect(profile: str, cloudpath: str) -> tuple[dict, pd.DataFrame]:
    tasks = pd.read_feather(task_feather_path(profile))
    task_ids = set(tasks["root_id"].astype("int64"))

    done: set[int] = set()
    reasons: dict[int, set[str]] = {}
    sidecar: dict[int, str] = {}
    for name in CloudFiles(cloudpath).list():
        head = name.split(".")[0]
        if not head.isdigit():
            continue
        root = int(head)
        if name.endswith(f".{OSSIFY_EXTENSION}"):
            done.add(root)
            continue
        kind, reason = marker_parts(name)
        if kind is not None:
            reasons.setdefault(root, set()).add(f"{kind}: {reason}")
        elif name.endswith("_error.json"):
            stage = (
                name.split(".", 1)[1].removeprefix("osy_").removesuffix("_error.json")
            )
            reasons.setdefault(root, set()).add(f"{stage} error")
            sidecar[root] = name

    cell_of: dict[int, int] = {}
    if os.path.exists(candidates_path(profile)):
        cand = pd.read_feather(candidates_path(profile))
        cell_of = dict(zip(cand["root_id"], cand["cell_id"]))

    missing = sorted(task_ids - done)
    drops = pd.DataFrame(
        {
            "root_id": pd.array(missing, dtype="int64"),
            "cell_id": pd.array([cell_of.get(r) for r in missing], dtype="Int64"),
            "reason": pd.array(
                [
                    "; ".join(sorted(reasons[r])) if r in reasons else NOT_ATTEMPTED
                    for r in missing
                ],
                dtype="string",
            ),
            "detail": pd.array([sidecar.get(r) for r in missing], dtype="string"),
        }
    )

    def constant(column: str):
        if column not in tasks or tasks[column].isna().all():
            return None
        value = tasks[column].iloc[0]
        return value.item() if hasattr(value, "item") else value

    record = {
        "stage": "skeletons",
        "built": datetime.now().astimezone().isoformat(timespec="seconds"),
        "config": profile,
        "inputs": {
            "datastack": constant("datastack_name"),
            "materialization": constant("materialization_version"),
            "skeleton_version": constant("skeleton_version"),
            "compartment_model": constant("compartment_model"),
        },
        "commit": _commit(),
        "asked": len(task_ids),
        "rows": len(task_ids & done),
        "dropped": {k: int(v) for k, v in drops["reason"].value_counts().items()},
        "complete": NOT_ATTEMPTED not in set(drops["reason"]),
    }
    return record, drops


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "profile", help="Config profile under config/ (e.g. v1dd_v1512)"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print the record, write nothing"
    )
    args = parser.parse_args()

    cloudpath = os.environ.get("CF_CLOUDPATH")
    if cloudpath is None:
        raise ValueError("Must set CF_CLOUDPATH")
    record, drops = collect(args.profile, cloudpath)
    print(json.dumps(record, indent=2))
    if args.dry_run:
        print(f"dry run: nothing written to {cloudpath}")
        return
    cf = CloudFiles(cloudpath)
    buf = io.BytesIO()
    drops.to_parquet(buf, index=False)
    record_name, drops_name = record_file(args.profile), drops_file(args.profile)
    cf.put(drops_name, buf.getvalue())
    cf.put_json(record_name, record)
    print(f"wrote {record_name} and {drops_name} ({len(drops)} rows) to {cloudpath}")


if __name__ == "__main__":
    main()
