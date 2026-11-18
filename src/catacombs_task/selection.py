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
