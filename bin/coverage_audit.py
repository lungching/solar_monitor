"""Coverage audit for PVDAQ prize CSV files.

Usage: python audit_coverage.py path/to/*.csv
"""
import sys
from pathlib import Path

import pandas as pd


def audit(path: Path) -> None:
    # Read only the timestamp column so the 188 MB tracker file stays cheap.
    t = pd.read_csv(path, usecols=["measured_on"], parse_dates=["measured_on"])["measured_on"]
    t = t.sort_values().reset_index(drop=True)

    deltas = t.diff().dropna().dt.total_seconds() / 60
    step = deltas.mode().iloc[0]  # most common spacing in minutes
    first, last = t.iloc[0], t.iloc[-1]
    unique = t.nunique()
    expected = int((last - first).total_seconds() // (step * 60)) + 1

    print(f"\n{path.name}")
    print(f"  range:      {first}  ->  {last}")
    print(f"  step:       {step:g} min (most common)")
    print(f"  rows:       {len(t):,}  unique: {unique:,}  expected on full grid: {expected:,}")
    print(f"  missing:    {expected - unique:,}   duplicated rows: {int(t.duplicated().sum()):,}")

    dup_days = sorted(t[t.duplicated(keep=False)].dt.date.unique())
    if dup_days:
        print(f"  duplicate timestamps on: {dup_days}")

    gaps = pd.DataFrame({"gap_ends_at": t, "gap_min": deltas.reindex(t.index)})
    gaps = gaps[gaps["gap_min"] > step].nlargest(3, "gap_min")
    if not gaps.empty:
        print("  largest gaps:")
        print(gaps.to_string(index=False))


if __name__ == "__main__":
    for p in sorted(Path(x) for x in sys.argv[1:]):
        audit(p)