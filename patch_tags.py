"""Replace synapse ``tag`` labels in uploaded cells with labels from a synapse-label Delta table.

A one-off backfill: the spine/shaft/soma labels from a new model exist only as a Delta
table (meshmash-deployment ``synapse_predictions``), not yet as a CAVE reference table,
so they cannot be attached at build time. This rewrites cells in place in
``CF_CLOUDPATH``, in one pass per cell:

* ``post_syn`` (inputs) of every root, and ``pre_syn`` (outputs) of the roots in
  ``--pre-syn-ids-file`` (the axon cohort):
  ``tag`` <- ``pred_label`` (spine / shaft / soma), null where the table has no label;
  ``value`` <- ``posterior_max``; the old reference table's ``id_<table>`` /
  ``deleted_<table>`` columns are dropped
* ``cell.meta["tag_sources"][<annotation>]`` records the table URI and Delta version

Both annotations are patched in the same pass, never in a second run: GCS may serve a
just-overwritten object stale for up to an hour, so a second pass could read the old
cell and undo the first.

Input labels are looked up two ways:

1. **By root.** If the cell's root id is in the table, its rows come from the one
   ``root_id_bucket`` partition (Iceberg ``bucket[N]`` on ``root_id``: murmur3 of the
   8-byte little-endian id), latest ``attempt_id`` for that root.
2. **By synapse id.** Otherwise (the root was edited since the model ran) every
   synapse id of the cell is looked up across the whole table.

Output labels belong to the partner's root, so they are always looked up by synapse
id. All by-id lookups share one scan; where a synapse appears under several roots,
the latest attempt and then the highest ``posterior_max`` wins.

A cell whose ``tag_source`` already matches the table URI and version is skipped,
so an interrupted run can be restarted. Every root's outcome is written to
``config/<profile>/tasks/<profile>.patch_tags.csv`` (or ``--manifest``).
Invalidate and re-extract the patched roots in s2 afterwards.

    poe patch_tags -e <profile> -- --delta gs://.../p-<hash> --dry-run --limit 20
    poe patch_tags -e <profile> -- --delta gs://.../p-<hash> --pre-syn-ids-file axon_roots.txt -j 24
"""

import argparse
import json
import os
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import ossify
import pandas as pd
import polars as pl
from deltalake import DeltaTable

from catacombs_task.paths import task_feather_path
from catacombs_task.task import OSSIFY_EXTENSION

POST, PRE = "post_syn", "pre_syn"
TAG, VALUE = "tag", "value"
CONFIG_ROOT = Path(__file__).parent / "config"


def murmur3_32(data: bytes, seed: int = 0) -> int:
    c1, c2 = 0xCC9E2D51, 0x1B873593
    h, n = seed, len(data)
    for i in range(0, n // 4 * 4, 4):
        k = int.from_bytes(data[i : i + 4], "little")
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        k = (k * c2) & 0xFFFFFFFF
        h ^= k
        h = ((h << 13) | (h >> 19)) & 0xFFFFFFFF
        h = (h * 5 + 0xE6546B64) & 0xFFFFFFFF
    tail, k = data[n // 4 * 4 :], 0
    for j, b in enumerate(tail):
        k |= b << (8 * j)
    if tail:
        k = (k * c1) & 0xFFFFFFFF
        k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF
        h ^= (k * c2) & 0xFFFFFFFF
    h ^= n
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    return h


def bucket_of(root_id: int, n_buckets: int) -> int:
    """Iceberg ``bucket[N]`` of an int64."""
    return (murmur3_32(struct.pack("<q", root_id)) & 0x7FFFFFFF) % n_buckets


def n_buckets_of(delta_uri: str) -> int:
    """Bucket count from the table's ``_meshmash/partitions.json`` (``bucket[N]``)."""
    from cloudfiles import CloudFiles

    spec = CloudFiles(delta_uri).get("_meshmash/partitions.json")
    text = json.dumps(json.loads(spec)) if spec else ""
    if "bucket[" not in text:
        raise ValueError(
            f"no bucket[N] partition spec in {delta_uri}/_meshmash/partitions.json"
        )
    return int(text.split("bucket[", 1)[1].split("]", 1)[0])


def best_per_synapse(df: pl.DataFrame) -> pd.DataFrame:
    """One row per synapse: latest attempt, then highest posterior."""
    df = df.sort(["attempt_id", "posterior_max"], descending=True).unique(
        "synapse_id", keep="first"
    )
    return (
        df.select("synapse_id", "pred_label", "posterior_max")
        .to_pandas()
        .set_index("synapse_id")
    )


class Patcher:
    def __init__(
        self,
        cloudpath: str,
        delta_uri: str,
        version: int,
        dry_run: bool,
        pre_roots: set[int],
    ):
        self.cloudpath, self.delta_uri, self.version, self.dry_run = (
            cloudpath,
            delta_uri,
            version,
            dry_run,
        )
        self.source = {
            "uri": delta_uri,
            "delta_version": version,
            "column": "pred_label",
        }
        self.pre_roots = pre_roots
        #: Labels found by synapse id, for fallback cells' inputs and for outputs.
        self.by_synapse = pd.DataFrame(columns=["pred_label", "posterior_max"])

    def scan(self) -> pl.LazyFrame:
        return pl.scan_delta(self.delta_uri, version=self.version)

    def load(self, rid: int) -> ossify.Cell:
        return ossify.load_cell(f"{self.cloudpath}/{rid}.{OSSIFY_EXTENSION}")

    def wanted(self, rid: int) -> list[str]:
        return [POST, PRE] if rid in self.pre_roots else [POST]

    def done(self, rid: int, cell: ossify.Cell) -> bool:
        sources = cell.meta.get("tag_sources") or {}
        return all(sources.get(a) == self.source for a in self.wanted(rid))

    def _patch_layer(
        self, cell: ossify.Cell, annotation: str, labels: pd.DataFrame
    ) -> dict:
        layer = cell.annotations[annotation]
        ids = layer.nodes.index
        new = labels.reindex(ids)
        old = (
            layer.nodes[TAG]
            if TAG in layer.nodes.columns
            else pd.Series(pd.NA, index=ids)
        )
        tag = new["pred_label"].astype("string").rename(TAG)
        stale = [
            c
            for c in layer.nodes.columns
            if c in (TAG, VALUE) or c.startswith(("id_synapse_", "deleted_synapse_"))
        ]
        layer.drop_features(stale)
        layer.add_feature(tag)
        layer.add_feature(new["posterior_max"].astype("float32").rename(VALUE))
        cell.meta.setdefault("tag_sources", {})[annotation] = self.source
        both = old.notna().to_numpy() & tag.notna().to_numpy()
        short = "post" if annotation == POST else "pre"
        return {
            f"n_{short}": len(ids),
            f"n_{short}_labelled": int(tag.notna().sum()),
            f"n_{short}_spine": int((tag == "spine").sum()),
            f"n_{short}_shaft": int((tag == "shaft").sum()),
            f"{short}_agree_with_old": float(
                (old.to_numpy()[both] == tag.to_numpy()[both]).mean()
            )
            if both.any()
            else np.nan,
        }

    def patch(self, rid: int, post_labels: pd.DataFrame | None, mode: str) -> dict:
        """Load, patch inputs (``post_labels``, or by synapse id when None) and,
        for ``pre_roots``, outputs by synapse id; then save."""
        try:
            cell = self.load(rid)
            if self.done(rid, cell):
                return {"root_id": rid, "status": "already_patched", "mode": mode}
            record = {
                "root_id": rid,
                "status": "dry_run" if self.dry_run else "patched",
                "mode": mode,
            }
            record |= self._patch_layer(
                cell, POST, self.by_synapse if post_labels is None else post_labels
            )
            if rid in self.pre_roots:
                record |= self._patch_layer(cell, PRE, self.by_synapse)
            if not self.dry_run:
                ossify.save_cell(
                    cell,
                    f"{self.cloudpath}/{rid}.{OSSIFY_EXTENSION}",
                    allow_overwrite=True,
                )
            return record
        except Exception as e:
            return {
                "root_id": rid,
                "status": "error",
                "mode": mode,
                "error": f"{type(e).__name__}: {e}",
            }


def run_bucket(p: Patcher, bucket: int, roots: list[int]) -> list[dict]:
    """Patch the cells whose root is in the table, all in one ``root_id_bucket``."""
    rows = (
        p.scan()
        .filter((pl.col("root_id_bucket") == bucket) & pl.col("root_id").is_in(roots))
        .select("root_id", "attempt_id", "synapse_id", "pred_label", "posterior_max")
        .collect()
    )
    rows = rows.filter(
        pl.col("attempt_id") == pl.col("attempt_id").max().over("root_id")
    )
    return [
        p.patch(rid, best_per_synapse(rows.filter(pl.col("root_id") == rid)), "root")
        for rid in roots
    ]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "profile", help="Config profile under config/ (e.g. microns_v1987)"
    )
    parser.add_argument(
        "--delta", required=True, help="Delta table URI of synapse labels"
    )
    parser.add_argument(
        "--delta-version",
        type=int,
        help="Delta version to read (default: latest, recorded)",
    )
    parser.add_argument(
        "--ids-file",
        help="Patch only these roots (default: every root in the task feather)",
    )
    parser.add_argument(
        "--pre-syn-ids-file",
        help="Also patch output (pre_syn) tags of these roots, by synapse id",
    )
    parser.add_argument(
        "--limit", type=int, help="Patch at most this many roots (for a trial)"
    )
    parser.add_argument(
        "-j",
        "--workers",
        type=int,
        default=16,
        help="Cells in flight at once (default 16)",
    )
    parser.add_argument(
        "--manifest",
        help="Output CSV (default config/<profile>/tasks/<profile>.patch_tags.csv)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Compute and report; upload nothing"
    )
    args = parser.parse_args()

    cloudpath = os.environ.get("CF_CLOUDPATH")
    if cloudpath is None:
        raise ValueError("Must set CF_CLOUDPATH")
    if args.ids_file:
        roots = [int(x) for x in Path(args.ids_file).read_text().split() if x.strip()]
    else:
        roots = (
            pd.read_feather(task_feather_path(args.profile))["root_id"]
            .astype("int64")
            .tolist()
        )
    roots = list(dict.fromkeys(roots))[: args.limit]
    manifest = Path(
        args.manifest
        or CONFIG_ROOT / args.profile / "tasks" / f"{args.profile}.patch_tags.csv"
    )

    pre_roots: set[int] = set()
    if args.pre_syn_ids_file:
        pre_roots = {
            int(x) for x in Path(args.pre_syn_ids_file).read_text().split() if x.strip()
        } & set(roots)
    version = (
        args.delta_version
        if args.delta_version is not None
        else DeltaTable(args.delta).version()
    )
    p = Patcher(cloudpath, args.delta, version, args.dry_run, pre_roots)
    n_buckets = n_buckets_of(args.delta)
    t0 = time.time()
    in_table = set(
        p.scan()
        .select("root_id")
        .filter(pl.col("root_id").is_in(roots))
        .unique()
        .collect()["root_id"]
        .to_list()
    )
    fallback = [rid for rid in roots if rid not in in_table]
    print(f"{args.delta} @ version {version}, bucket[{n_buckets}]")
    print(
        f"{len(roots)} roots: inputs of {len(in_table)} by root id, {len(fallback)} by synapse id; "
        f"outputs of {len(pre_roots)} by synapse id ({time.time() - t0:.0f}s)",
        flush=True,
    )

    # Every synapse id looked up by id (fallback inputs, all outputs) in one scan.
    def synapse_ids(rid):
        try:
            cell = p.load(rid)
            if p.done(rid, cell):
                return []
            parts = [cell.annotations[POST].nodes.index] if rid not in in_table else []
            if rid in pre_roots:
                parts.append(cell.annotations[PRE].nodes.index)
            return [np.asarray(x, dtype="int64") for x in parts]
        except Exception:
            return []  # reported when the cell is patched

    by_id_roots = list(dict.fromkeys(fallback + [r for r in roots if r in pre_roots]))
    if by_id_roots:
        with ThreadPoolExecutor(args.workers) as pool:
            chunks = [a for parts in pool.map(synapse_ids, by_id_roots) for a in parts]
        all_ids = pl.DataFrame(
            {"synapse_id": np.unique(np.concatenate(chunks or [np.empty(0, "int64")]))}
        )
        print(
            f"by synapse id: scanning for {len(all_ids)} synapse ids of {len(by_id_roots)} cells "
            f"({(time.time() - t0) / 60:.1f} min)",
            flush=True,
        )
        hits = (
            p.scan()
            .select("synapse_id", "attempt_id", "pred_label", "posterior_max")
            .join(all_ids.lazy(), on="synapse_id", how="semi")
            .collect()
        )
        p.by_synapse = best_per_synapse(hits)
        print(
            f"by synapse id: {len(p.by_synapse)} of {len(all_ids)} found ({(time.time() - t0) / 60:.1f} min)",
            flush=True,
        )

    records: list[dict] = []
    by_bucket: dict[int, list[int]] = {}
    for rid in in_table:
        by_bucket.setdefault(bucket_of(rid, n_buckets), []).append(rid)
    with ThreadPoolExecutor(args.workers) as pool:
        futures = [pool.submit(run_bucket, p, b, rs) for b, rs in by_bucket.items()]
        for i, f in enumerate(as_completed(futures), 1):
            records += f.result()
            if i % 50 == 0 or i == len(futures):
                print(
                    f"by root: {i}/{len(futures)} buckets, {len(records)} cells, "
                    f"{(time.time() - t0) / 60:.1f} min",
                    flush=True,
                )
    if fallback:
        with ThreadPoolExecutor(args.workers) as pool:
            records += list(
                pool.map(lambda rid: p.patch(rid, None, "synapse"), fallback)
            )
        print(
            f"by synapse id: {len(fallback)} cells, {(time.time() - t0) / 60:.1f} min",
            flush=True,
        )

    df = pd.DataFrame(records)
    for short in ("post", "pre"):
        if f"n_{short}" in df:
            df[f"{short}_labelled_fraction"] = (
                df[f"n_{short}_labelled"] / df[f"n_{short}"]
            )
    manifest.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(manifest, index=False)
    print(df.groupby(["mode", "status"]).size().to_string())
    ok = df[df.status.isin(["patched", "dry_run"])]
    for short, what in (("post", "inputs"), ("pre", "outputs")):
        if len(ok) and f"{short}_labelled_fraction" in ok:
            x = ok[ok[f"n_{short}"].notna()]
            print(
                f"{what}: {len(x)} cells, labelled fraction median {x[f'{short}_labelled_fraction'].median():.3f}, "
                f"{(x[f'{short}_labelled_fraction'] < 0.9).sum()} under 90%; "
                f"agreement with old tags median {x[f'{short}_agree_with_old'].median():.3f}"
            )
    print(f"manifest: {manifest}  ({(time.time() - t0) / 60:.0f} min)")
    sys.exit(1 if (df.status == "error").any() else 0)


if __name__ == "__main__":
    main()
