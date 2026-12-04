"""Build cells locally, without the skeleton service, and upload them like a worker.

For cells the CAVE skeleton service will not or cannot skeletonize correctly (a root on
its refusal list, a generation that keeps timing out, a root whose soma the service
cannot place), ``ossify.load_cell_from_l2graph`` builds the skeleton here from the L2
graph and L2 cache. With ``method="pcg_skel"`` and the service's ``soma_radius`` it
reproduces the service's skeleton. Everything after loading is the worker's own path
(``task.py``): the singlet and L2-cache checks, ``extract_features``,
``assign_compartments`` and ``upload_cell`` to ``{root_id}.osy`` in ``CF_CLOUDPATH``.

The soma is anchored on the profile's own soma detection when its ``build.py`` defines
``soma_points(client, root_ids, timestamp) -> {root_id: [x, y, z] nm}``: the skeleton is rooted at
the vertex nearest that point and the soma collapsed around it. That is the nucleus
the root was selected for, so it is the right anchor even when the root carries other
nuclei. Without the function, ossify finds the soma itself.

Each root's settings (datastack, materialization version, reference tables,
compartment model) come from its row in the profile's task feather, so a side-loaded
cell is built the same way a worker would have built it. A root not in the feather is
skipped, and so is a resolved one (``.osy`` or ``.err``) unless ``--replace`` is given.

    poe sideload -e <profile> -- <root_id> [<root_id> ...]          # build and upload
    poe sideload -e <profile> -- --ids-file ids.txt -j 8 --replace  # rebuild a list, 8 at a time
    poe sideload -e <profile> -- <root_id> ... --dry-run            # build, report, upload nothing

After an upload, ``poe cleanup_markers -e <profile>`` removes the root's stale
``.blocked`` markers.
"""

import argparse
import importlib.util
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import ossify
import pandas as pd
from caveclient import CAVEclient
from cloudfiles import CloudFiles

from catacombs_task.paths import task_feather_path
from catacombs_task.processing import assign_compartments, extract_features, upload_cell
from catacombs_task.task import L2_POSITION_COLUMNS, OSSIFY_EXTENSION, _is_pending

# The skeleton service's skeletonization settings (SkeletonService v4, via pcg_skel).
SERVICE_SKELETON_KWARGS = {"method": "pcg_skel", "soma_radius": 7500}
CONFIG_ROOT = Path(__file__).parent / "config"

_clients: dict[tuple, CAVEclient] = {}
_timestamps: dict[tuple, object] = {}


def load_recipe(profile: str):
    path = CONFIG_ROOT / profile / "build.py"
    spec = importlib.util.spec_from_file_location(f"catacombs_recipe_{profile}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def client_for(row: dict) -> CAVEclient:
    """An unpinned client: everything is queried live at ``timestamp_for(row)``, so a
    profile still builds after its materialization version has expired."""
    key = (row["datastack_name"], row["server_address"])
    if key not in _clients:
        _clients[key] = CAVEclient(key[0], server_address=key[1])
    return _clients[key]


def timestamp_for(row: dict):
    """The profile's materialization version's timestamp (kept after it expires)."""
    key = (row["datastack_name"], row["server_address"], row["materialization_version"])
    if key not in _timestamps:
        client, version = client_for(row), row["materialization_version"]
        _timestamps[key] = (
            client.materialize.get_version_metadata(int(version))["time_stamp"]
            if pd.notna(version)
            else client.materialize.get_timestamp()
        )
    return _timestamps[key]


def build_cell(
    row: dict, client: CAVEclient, timestamp, soma_point=None
) -> ossify.Cell:
    reference_tables = row["reference_tables"]
    reference_suffixes = row["reference_suffixes"]
    return ossify.load_cell_from_l2graph(
        int(row["root_id"]),
        client,
        synapses=True,
        reference_tables=list(reference_tables) if reference_tables is not None else [],
        reference_suffixes=dict(reference_suffixes)
        if reference_suffixes is not None
        else {},
        restore_properties=bool(row["restore_properties"]),
        omit_self_synapses=True,
        timestamp=timestamp,
        soma_point=np.asarray(soma_point, dtype=float)
        if soma_point is not None
        else None,
        skeleton_kwargs=SERVICE_SKELETON_KWARGS,
    )


def process(
    row: dict, soma_point, cloudpath: str, dry_run: bool, replace: bool = False
) -> tuple[bool, str]:
    """Build, check and (unless dry_run) upload one cell. Returns (ok, message)."""
    rid = int(row["root_id"])
    t0 = time.time()
    try:
        cell = build_cell(row, client_for(row), timestamp_for(row), soma_point)
        if len(cell.skeleton.vertex_df) <= 1:
            return False, f"[{rid}] single-vertex skeleton; not uploaded"
        n_uncached = int(cell.graph.nodes[L2_POSITION_COLUMNS].isna().any(axis=1).sum())
        if n_uncached:
            return (
                False,
                f"[{rid}] {n_uncached} L2 ids not in the L2 cache; not uploaded",
            )
        cell = extract_features(cell)
        if row["compartment_model"]:
            cell = assign_compartments(cell, row["compartment_model"])
    except Exception as e:
        return (
            False,
            f"[{rid}] FAILED after {time.time() - t0:.0f}s: {type(e).__name__}: {e}",
        )

    sk = cell.skeleton
    n_axon = (
        int(np.sum(sk.get_feature("is_axon")))
        if "is_axon" in sk.feature_names
        else None
    )
    anchor = ""
    if soma_point is not None:
        root_xyz = np.asarray(sk.vertices)[sk.root_positional]
        anchor = f", root {np.linalg.norm(root_xyz - np.asarray(soma_point)) / 1000:.1f} um from soma point"
    summary = (
        f"{sk.n_vertices} skeleton vertices, {len(cell.graph.nodes)} L2 nodes, "
        f"{len(cell.annotations['pre_syn'].nodes)} pre / {len(cell.annotations['post_syn'].nodes)} post synapses"
        + (f", {n_axon} axon vertices" if n_axon is not None else "")
        + anchor
    )
    if dry_run:
        return (
            True,
            f"[{rid}] built in {time.time() - t0:.0f}s: {summary} (dry run, not uploaded)",
        )
    upload_cell(f"{rid}.{OSSIFY_EXTENSION}", cell, cloudpath, overwrite=replace)
    return True, f"[{rid}] uploaded in {time.time() - t0:.0f}s: {summary}"


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "profile", help="Config profile under config/ (e.g. v1dd_v1650)"
    )
    parser.add_argument("root_ids", nargs="*", type=int)
    parser.add_argument(
        "--ids-file", help="file with one root id per line (adds to root_ids)"
    )
    parser.add_argument(
        "--replace", action="store_true", help="rebuild roots that already have a .osy"
    )
    parser.add_argument(
        "-j", "--workers", type=int, default=1, help="cells built at once (default 1)"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Build and report; upload nothing."
    )
    args = parser.parse_args()

    root_ids = list(args.root_ids)
    if args.ids_file:
        root_ids += [
            int(x) for x in Path(args.ids_file).read_text().split() if x.strip()
        ]
    root_ids = list(dict.fromkeys(root_ids))
    if not root_ids:
        parser.error("give root ids or --ids-file")

    cloudpath = os.environ.get("CF_CLOUDPATH")
    if cloudpath is None:
        raise ValueError("Must set CF_CLOUDPATH")
    cf = CloudFiles(cloudpath, progress=False)

    task_df = pd.read_feather(task_feather_path(args.profile)).set_index(
        "root_id", drop=False
    )
    todo = []
    for rid in root_ids:
        if rid not in task_df.index:
            print(f"[{rid}] not in the {args.profile} task feather; skipped")
        elif not args.replace and not _is_pending(cf, rid):
            print(
                f"[{rid}] already resolved (.osy or .err); skipped (--replace to rebuild)"
            )
        else:
            todo.append(task_df.loc[rid].to_dict())
    if not todo:
        sys.exit(0)

    recipe = load_recipe(args.profile)
    soma = {}
    if hasattr(recipe, "soma_points"):
        soma = recipe.soma_points(
            client_for(todo[0]), [r["root_id"] for r in todo], timestamp_for(todo[0])
        )
        missing = [int(r["root_id"]) for r in todo if int(r["root_id"]) not in soma]
        print(
            f"soma anchored on {args.profile}'s soma_points for {len(todo) - len(missing)} of {len(todo)} roots"
        )
        if missing:
            print(
                f"  no soma point for {len(missing)}; ossify finds their soma: {missing[:10]}"
            )
    else:
        print(
            f"{args.profile}'s build.py has no soma_points; ossify finds each soma itself"
        )

    failed = 0
    t_start = time.time()
    jobs = [
        (row, soma.get(int(row["root_id"])), cloudpath, args.dry_run, args.replace)
        for row in todo
    ]
    if args.workers <= 1:
        results = (process(*job) for job in jobs)
    else:
        pool = ProcessPoolExecutor(max_workers=args.workers)
        results = (
            f.result()
            for f in as_completed([pool.submit(process, *job) for job in jobs])
        )
    for i, (ok, message) in enumerate(results, 1):
        failed += not ok
        print(f"{i}/{len(jobs)} {message}", flush=True)
    print(
        f"done: {len(jobs) - failed} ok, {failed} failed in {(time.time() - t_start) / 60:.0f} min"
    )
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
