"""Pairwise descriptive associations on observed, unfilled feature values."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def correlations(frame):
    if not frame.order_id.is_unique:
        raise ValueError("Duplicate order_id")
    x = frame.loc[frame.actual_minutes.gt(0)].copy()
    x["weekday_iso"] = pd.to_datetime(x.query_ts).dt.dayofweek + 1
    x["distance_le50"] = x.accept_to_stop_km.where(x.accept_to_stop_km <= 50)
    result = []
    for cohort, data in [("all", x), ("up_to_24h", x[x.actual_minutes <= 1440])]:
        for column in ("courier_avg_min", "accept_to_stop_km", "accept_hour",
                       "pending_order_count", "weekday_iso", "distance_le50"):
            pair = data[[column, "actual_minutes"]].replace([np.inf, -np.inf], np.nan).dropna()
            result.append(dict(cohort=cohort, feature=column, n=len(pair), excluded=len(data)-len(pair),
                               pearson=pair.corr().iloc[0, 1],
                               spearman=pair.rank(method="average").corr().iloc[0, 1]))
    return pd.DataFrame(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--features", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    results = correlations(pd.read_parquet(args.features))
    args.out.mkdir(parents=True, exist_ok=False)
    results.to_csv(args.out / "correlations.csv", index=False)
    print(results.to_string(index=False))
