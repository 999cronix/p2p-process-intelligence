"""BPI Challenge 2019: XES -> CSV.

Die offizielle Quelle (4TU.ResearchData, CC BY 4.0) liefert nur eine 729 MB grosse
XES-Datei. Die Databricks-Notebooks lesen CSV. Dieses Skript konvertiert die XES
lokal (kein Databricks-Compute noetig) in ein flaches CSV mit pm4py-Standardspalten
(u. a. ``case:concept:name``, ``concept:name``, ``time:timestamp``).

Bezug der Rohdaten (ohne Login, direkter Datei-Link, MD5 4eb909242351193a61e1c15b9c3cc814):
    https://data.4tu.nl/articles/_/12715853

Nutzung:
    python -m venv .venv && .venv/bin/pip install "pm4py>=2.7" pandas pyarrow
    .venv/bin/python scripts/xes_to_csv.py /pfad/BPI_Challenge_2019.xes data/BPI_Challenge_2019.csv

Danach ins Unity-Catalog-Volume hochladen:
    databricks fs cp data/BPI_Challenge_2019.csv \
        dbfs:/Volumes/workspace/default/p2p/bpic2019/BPI_Challenge_2019.csv --overwrite
"""
from __future__ import annotations

import sys
import time

import pandas as pd
import pm4py


def main(src: str, dst: str) -> None:
    t0 = time.time()
    df = pm4py.read_xes(src)
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = df[col].dt.strftime("%Y-%m-%dT%H:%M:%S%z")
    df.to_csv(dst, index=False)
    print(
        f"{dst}: {len(df):,} Events, "
        f"{df['case:concept:name'].nunique():,} Cases, "
        f"{time.time() - t0:.0f}s"
    )


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: xes_to_csv.py <input.xes> <output.csv>")
    main(sys.argv[1], sys.argv[2])
