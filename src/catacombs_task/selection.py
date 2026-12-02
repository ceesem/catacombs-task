"""Root selection that remembers what it left out.

A recipe's ``get_candidates(client)`` returns every soma it considered, one row each::

    root_id    int64
    cell_id    int64   the soma/nucleus id
    excluded   str     why the root is not skeletonized; null for the ones that are

``build_tasks.py`` writes that frame beside the task feather
(``config/<profile>/tasks/<profile>.candidates.feather``) and builds tasks from the rows
with no exclusion, so the choice of roots is on record even after the materialization it
was made from has expired.
"""

import pandas as pd

NO_SEGMENT = "no segment at the soma point"


def single_soma_candidates(
    somas: pd.DataFrame, root: str = "pt_root_id", cell: str = "id"
) -> pd.DataFrame:
    """Candidates from a soma table: a root is kept when exactly one soma is on it."""
    n = somas.groupby(root)[cell].transform("size")
    excluded = pd.Series(None, index=somas.index, dtype="object")
    excluded[n > 1] = "root has " + n[n > 1].astype(str) + " somas"
    excluded[somas[root] == 0] = NO_SEGMENT
    return pd.DataFrame(
        {
            "root_id": somas[root].astype("int64").to_numpy(),
            "cell_id": somas[cell].astype("int64").to_numpy(),
            "excluded": excluded.to_numpy(),
        }
    )


def selected_root_ids(candidates: pd.DataFrame) -> list[int]:
    return candidates.loc[candidates["excluded"].isna(), "root_id"].tolist()


def l2_counts(
    client, root_ids, cache_path=None, *, batch=20, workers=8, save_every=200
) -> pd.Series:
    """Number of L2 ids under each root, indexed by root id.

    A root id never changes what it contains, so counts are cached by root id in
    ``cache_path`` (a parquet shared across profiles of a datastack) and only roots
    missing from it are queried. The cache is written as batches finish, so an
    interrupted run keeps what it counted.
    """
    import time
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from pathlib import Path

    roots = pd.Index(pd.unique(pd.Series(root_ids, dtype="int64")))
    cache = pd.Series(dtype="int64", name="n_l2")
    if cache_path is not None and Path(cache_path).exists():
        cache = pd.read_parquet(cache_path)["n_l2"]
    todo = roots.difference(cache.index).tolist()
    if todo:
        print(
            f"counting L2 ids for {len(todo)} roots ({len(roots) - len(todo)} cached)"
        )
        found = {}

        def save():
            nonlocal cache
            cache = pd.concat([cache, pd.Series(found, dtype="int64", name="n_l2")])
            cache = cache[~cache.index.duplicated()]
            found.clear()
            if cache_path is not None:
                Path(cache_path).parent.mkdir(parents=True, exist_ok=True)
                cache.rename_axis("root_id").to_frame().to_parquet(cache_path)

        def count(chunk, tries=6):
            for attempt in range(tries):
                try:
                    return client.chunkedgraph.get_leaves_many(chunk, stop_layer=2)
                except Exception:  # dropped connections and 5xx are routine over tens of thousands of roots
                    if attempt == tries - 1:
                        raise
                    time.sleep(5 * 2**attempt)

        chunks = [todo[i : i + batch] for i in range(0, len(todo), batch)]
        with ThreadPoolExecutor(workers) as ex:
            futs = [ex.submit(count, ch) for ch in chunks]
            for k, fut in enumerate(as_completed(futs), 1):
                found.update({int(r): len(v) for r, v in fut.result().items()})
                if k % save_every == 0:
                    save()
                    print(f"  {k}/{len(chunks)} batches")
        save()
    return cache.reindex(roots)


def exclude_small_roots(
    client, candidates: pd.DataFrame, min_l2: int, cache_path=None
) -> pd.DataFrame:
    """Mark kept roots with fewer than ``min_l2`` L2 ids as excluded.

    Catches somas whose root is, in the current graph, only a fragment (e.g. a nucleus
    detached from its cell body).
    """
    out = candidates.copy()
    keep = out["excluded"].isna()
    n = l2_counts(client, out.loc[keep, "root_id"], cache_path)
    n_row = out.loc[keep, "root_id"].map(n)
    small = n_row[n_row < min_l2]
    out.loc[small.index, "excluded"] = (
        "root has " + small.astype(str) + f" L2 ids (< {min_l2})"
    )
    return out
