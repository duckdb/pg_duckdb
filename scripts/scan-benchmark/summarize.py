#!/usr/bin/env python3
"""Prints markdown tables comparing two builds from micro/results.tsv.

The builds are the first two of $BUILDS (default "main head"), the first one being the baseline."""

import collections
import os
import statistics as st

DIR = os.path.dirname(os.path.abspath(__file__))
BASE, NEW = os.environ.get("BUILDS", "main head").split()[:2]


def micro(path):
    runs = collections.defaultdict(list)
    configs, queries = [], []
    for line in open(path):
        build, cfg, query, ms = line.rstrip("\n").split("\t")
        if not ms:
            continue
        runs[(cfg, query, build)].append(float(ms))
        if cfg not in configs:
            configs.append(cfg)
        if query not in queries:
            queries.append(query)
    for cfg in configs:
        print(f"\n#### `{cfg}`\n")
        print(
            f"| query | {BASE} (ms) | {NEW} (ms) | {NEW} / {BASE} | {BASE} range | {NEW} range |"
        )
        print("|---|---:|---:|---:|---|---|")
        for q in queries:
            b, a = runs.get((cfg, q, BASE)), runs.get((cfg, q, NEW))
            if not b or not a:
                continue
            mb, ma = st.median(b), st.median(a)
            r = ma / mb
            mark = f"**{r:.2f}**" if r >= 1.10 or r <= 0.90 else f"{r:.2f}"
            print(
                f"| {q} | {mb:.0f} | {ma:.0f} | {mark} | {min(b):.0f}–{max(b):.0f} | {min(a):.0f}–{max(a):.0f} |"
            )


if __name__ == "__main__":
    micro(os.path.join(DIR, "micro", "results.tsv"))
