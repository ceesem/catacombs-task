"""Build cells locally, without the skeleton service, and upload them like a worker.

For cells the CAVE skeleton service will not or cannot skeletonize (a root on its
refusal list, a generation that keeps timing out), ``ossify.load_cell_from_l2graph``
builds the skeleton here from the L2 graph and L2 cache. With
``method="pcg_skel"`` and the service's ``soma_radius`` it reproduces the service's
skeleton. Everything after loading is the worker's own path (``task.py``): the
singlet and L2-cache checks, ``extract_features``, ``assign_compartments`` and
``upload_cell`` to ``{root_id}.osy`` in ``CF_CLOUDPATH``.

Each root's settings (datastack, materialization version, reference tables,
compartment model) come from its row in the profile's task feather, so a side-loaded
cell is built the same way a worker would have built it. A root not in the feather,
or already resolved (``.osy`` or ``.err``), is skipped.

    poe sideload -e <profile> -- <root_id> [<root_id> ...]            # build and upload
    poe sideload -e <profile> -- <root_id> ... --dry-run              # build, report, upload nothing

After an upload, ``poe cleanup_markers -e <profile>`` removes the root's stale
``.blocked`` markers.
"""

import argparse
import os
import sys
import time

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


def build_cell(row: pd.Series, client: CAVEclient) -> ossify.Cell:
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
        timestamp=client.materialize.get_timestamp(),
        skeleton_kwargs=SERVICE_SKELETON_KWARGS,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "profile", help="Config profile under config/ (e.g. v1dd_v1650)"
    )
    parser.add_argument("root_ids", nargs="+", type=int)
    parser.add_argument(
        "--dry-run", action="store_true", help="Build and report; upload nothing."
    )
    args = parser.parse_args()

    cloudpath = os.environ.get("CF_CLOUDPATH")
    if cloudpath is None:
        raise ValueError("Must set CF_CLOUDPATH")
    cf = CloudFiles(cloudpath, progress=False)

    task_df = pd.read_feather(task_feather_path(args.profile)).set_index(
        "root_id", drop=False
    )
    clients: dict[tuple, CAVEclient] = {}
    failed = 0

    for rid in args.root_ids:
        if rid not in task_df.index:
            print(f"[{rid}] not in the {args.profile} task feather; skipped")
            continue
        if not _is_pending(cf, rid):
            print(f"[{rid}] already resolved (.osy or .err); skipped")
            continue
        row = task_df.loc[rid]
        key = (
            row["datastack_name"],
            row["server_address"],
            row["materialization_version"],
        )
        if key not in clients:
            version = row["materialization_version"]
            clients[key] = CAVEclient(
                key[0],
                server_address=key[1],
                version=int(version) if pd.notna(version) else None,
            )
        client = clients[key]

        t0 = time.time()
        try:
            cell = build_cell(row, client)
            if len(cell.skeleton.vertex_df) <= 1:
                print(f"[{rid}] single-vertex skeleton; not uploaded")
                failed += 1
                continue
            n_uncached = int(
                cell.graph.nodes[L2_POSITION_COLUMNS].isna().any(axis=1).sum()
            )
            if n_uncached:
                print(f"[{rid}] {n_uncached} L2 ids not in the L2 cache; not uploaded")
                failed += 1
                continue
            cell = extract_features(cell)
            if row["compartment_model"]:
                cell = assign_compartments(cell, row["compartment_model"])
        except Exception as e:
            print(
                f"[{rid}] FAILED after {time.time() - t0:.0f}s: {type(e).__name__}: {e}"
            )
            failed += 1
            continue

        n_axon = (
            int(np.sum(cell.skeleton.get_feature("is_axon")))
            if "is_axon" in cell.skeleton.feature_names
            else None
        )
        summary = (
            f"{cell.skeleton.n_vertices} skeleton vertices, {len(cell.graph.nodes)} L2 nodes, "
            f"{len(cell.annotations['pre_syn'].nodes)} pre / {len(cell.annotations['post_syn'].nodes)} post synapses"
            + (f", {n_axon} axon vertices" if n_axon is not None else "")
        )
        if args.dry_run:
            print(
                f"[{rid}] built in {time.time() - t0:.0f}s: {summary} (dry run, not uploaded)"
            )
            continue
        upload_cell(f"{rid}.{OSSIFY_EXTENSION}", cell, cloudpath)
        print(f"[{rid}] uploaded in {time.time() - t0:.0f}s: {summary}")

    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
