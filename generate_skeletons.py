"""Pre-generate skeletons server-side for a config profile.

The ``ossify`` batch loader used by the workers (``load_cell_batch_from_client``
in ``processing.py``) only *downloads* skeletons the CAVE skeleton service has
already produced — it does not generate them on demand. This driver is the
generation pre-pass: it enumerates the run's ``root_ids`` from the task feather
and fires ``client.skeleton.generate_bulk_skeletons_async(...)`` so the service
starts building them, then returns immediately. Generation continues on the
backend and can take a while, so this is its **own command** — run it, wait for
the backend to catch up, then ``insert_tasks`` / launch workers.

    poe build_tasks       -e <profile>   # 1. enumerate the cells
    poe generate_skeletons -e <profile>  # 2. THIS: kick off server-side generation, then wait
    poe insert_tasks      -e <profile>   # 3. seed the queue (batches of TASK_BATCH_SIZE)
    poe launch_worker     -e <profile>   # 4. workers download + assemble

Configuration comes from the same layered env as the other tasks
(``config/common.env`` + ``config/<profile>/task.env``); the datastack, server,
and skeleton version are read straight from the feather so they can never
disagree with what ``build_tasks.py`` wrote. If ``CF_CLOUDPATH`` is set, cells
already assembled there are skipped (via ``filter_tasks``), so a re-run only
generates what is still outstanding. Of what is left, root_ids the skeleton
service already has (``skeletons_exist``) are not submitted again.

If workers ran before generation caught up, they leave a retryable
``{root_id}.blocked.skeleton_not_exist`` marker in ``CF_CLOUDPATH`` for every cell
whose skeleton did not exist yet. Re-run with ``--from-markers`` to rebuild a
targeted generation call from exactly those ids (``skeleton_not_exist_ids``),
wait, then re-insert / relaunch workers to pick them up.

Run it with a profile:  ``poe generate_skeletons -e <profile>``.
"""

import argparse
import os
import sys
from time import sleep

import pandas as pd
from caveclient import CAVEclient

from catacombs_task.paths import task_feather_path
from catacombs_task.task import filter_tasks, skeleton_not_exist_ids

# CAVE's generate_bulk_skeletons_async processes at most this many root_ids per
# call (caveclient.skeletonservice.MAX_BULK_ASYNCHRONOUS_SKELETONS); larger runs
# are submitted in successive chunks.
BULK_ASYNC_LIMIT = 10_000
# skeletons_exist answers at most this many root_ids per call
# (caveclient.skeletonservice.MAX_SKELETONS_EXISTS_QUERY_SIZE).
EXISTS_QUERY_LIMIT = 1_000


def missing_skeleton_ids(client, root_ids, skeleton_version) -> list[int]:
    """The root_ids the skeleton service has no skeleton for yet."""
    missing = []
    for i in range(0, len(root_ids), EXISTS_QUERY_LIMIT):
        chunk = [int(r) for r in root_ids[i : i + EXISTS_QUERY_LIMIT]]
        exists = client.skeleton.skeletons_exist(
            root_ids=chunk, skeleton_version=skeleton_version
        )
        missing.extend(r for r in chunk if not exists.get(r, False))
    return missing


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "profile", help="Config profile under config/ (e.g. v1dd, microns)"
    )
    parser.add_argument(
        "--no-ask",
        action="store_true",
        help="Skip the confirmation prompt and submit immediately (for scripting). "
        "Via poe: `poe generate_skeletons -e <profile> -- --no-ask`.",
    )
    parser.add_argument(
        "--from-markers",
        action="store_true",
        help="Generate only the cells a worker skipped because their skeleton did "
        "not exist yet (the `.blocked.skeleton_not_exist` markers in CF_CLOUDPATH), "
        "instead of the whole feather. Use this to rebuild a targeted generation "
        "call from a run's leftovers. Requires CF_CLOUDPATH. "
        "Via poe: `poe generate_skeletons -e <profile> -- --from-markers`.",
    )
    args = parser.parse_args()
    profile = args.profile

    parameter_filename = task_feather_path(profile)
    task_df = pd.read_feather(parameter_filename)

    original_number = len(task_df)
    target_cloudpath = os.environ.get("CF_CLOUDPATH")
    if args.from_markers:
        # Re-request only what a prior run flagged as not-yet-generated. These
        # markers are unresolved by construction, so no extra filter_tasks pass.
        if not target_cloudpath:
            print("--from-markers requires CF_CLOUDPATH to locate the markers.")
            return
        marker_ids = set(skeleton_not_exist_ids(target_cloudpath))
        task_df = task_df[task_df["root_id"].isin(marker_ids)]
    elif target_cloudpath:
        # Skip cells already assembled in the output dir so a re-run only
        # regenerates what is still outstanding (generation is otherwise
        # idempotent, just wasteful).
        task_df = filter_tasks(task_df, target_cloudpath)

    if len(task_df) == 0:
        print(
            "No skeletons flagged .blocked.skeleton_not_exist to regenerate!"
            if args.from_markers
            else "No skeletons to generate!"
        )
        return

    datastack = task_df["datastack_name"].iloc[0]
    server = task_df["server_address"].iloc[0]
    skeleton_version = int(task_df["skeleton_version"].iloc[0])
    materialization_version = (
        int(task_df["materialization_version"].iloc[0])
        if "materialization_version" in task_df.columns
        else None
    )
    client = CAVEclient(
        datastack, server_address=server, version=materialization_version
    )

    # Ask the skeleton service which of these it already has: the output dir only
    # says what has been assembled, not what has been generated.
    candidate_ids = task_df["root_id"].tolist()
    root_ids = missing_skeleton_ids(client, candidate_ids, skeleton_version)
    n_already_exist = len(candidate_ids) - len(root_ids)
    n_chunks = -(-len(root_ids) // BULK_ASYNC_LIMIT)  # ceil division

    print("── generate_skeletons ────────────────────────────────")
    print(f"  profile        : {profile}")
    print(f"  datastack      : {datastack}")
    print(f"  skeleton ver   : {skeleton_version}")
    print(f"  feather        : {parameter_filename}")
    if args.from_markers:
        print("  source         : .blocked.skeleton_not_exist markers (--from-markers)")
        print(
            f"  root_ids       : {len(root_ids)} to generate "
            f"({original_number - len(candidate_ids)} not flagged, skipped)"
        )
    else:
        print(
            f"  root_ids       : {len(root_ids)} to generate "
            f"({original_number - len(candidate_ids)} already assembled, skipped)"
        )
    print(f"  already exist  : {n_already_exist} (skeleton service has them, skipped)")
    print(f"  async requests : {n_chunks} chunk(s) of ≤{BULK_ASYNC_LIMIT}")
    print("───────────────────────────────────────────────────────")

    if not root_ids:
        print("The skeleton service already has every one of them; nothing to submit.")
        print(f"Next:  poe insert_tasks -e {profile}")
        return

    # Confirm before kicking off backend generation — this can enqueue a large,
    # long-running server-side job. --no-ask bypasses for scripted runs; a
    # non-interactive shell without it refuses rather than block on input().
    if not args.no_ask:
        if not sys.stdin.isatty():
            print(
                "Non-interactive shell: re-run with --no-ask to submit without "
                "confirmation."
            )
            return
        if input("Submit generation? [y/N] ").strip().lower() not in ("y", "yes"):
            print("Aborted; nothing submitted.")
            return

    total_estimate = 0.0
    for i in range(0, len(root_ids), BULK_ASYNC_LIMIT):
        chunk = root_ids[i : i + BULK_ASYNC_LIMIT]
        result = client.skeleton.generate_bulk_skeletons_async(
            chunk,
            datastack_name=datastack,
            skeleton_version=skeleton_version,
        )
        # The async call returns an estimated time in seconds (older servers may
        # return a non-numeric payload); accumulate it when it is a number.
        if isinstance(result, (int, float)):
            total_estimate += float(result)
        sleep(30)
    print(
        f"Submitted {len(root_ids)} root_ids for generation "
        f"(estimated ~{total_estimate / 60:.1f} min of backend work)."
    )
    print(f"Wait for the backend to finish, then:  poe insert_tasks -e {profile}")


if __name__ == "__main__":
    main()
