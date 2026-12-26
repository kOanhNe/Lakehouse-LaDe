"""Independent CSV checks for inferred activity, day balances and thresholds."""
import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

DEFAULT_SOURCE = Path("data/delivery_yt.csv")
THRESHOLD = 485
DAY = pd.Timedelta(days=1)


def read_source(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def parse(raw):
    def stamp(field):
        return pd.to_datetime("2022-" + raw[field], format="%Y-%m-%d %H:%M:%S", errors="coerce")

    return raw.assign(accept_ts=stamp("accept_time"), delivery_ts=stamp("delivery_time"))


def clean(parsed):
    """Projection for duration-only queries. GPS quality does not filter this cohort."""
    keys = ["order_id", "courier_id", "region_id"]
    df = parsed.loc[parsed.delivery_ts > parsed.accept_ts, keys + ["accept_ts", "delivery_ts"]].copy()
    for key in keys:
        df[key] = df[key].astype("int64")
    df["delivery_minutes"] = (df.delivery_ts - df.accept_ts).dt.total_seconds() / 60
    df["order_date"] = df.accept_ts.dt.normalize()
    return df


def scd2(orders, small_first=True):
    keys = ["courier_id", "order_date"]
    groups = orders.groupby(keys + ["region_id"]).size().reset_index(name="n")
    winners = groups.loc[groups.n == groups.groupby(keys).n.transform("max")]
    ties = winners.duplicated(keys).sum()
    top = winners.drop_duplicates(keys, keep="first" if small_first else "last")
    changes = top.region_id.ne(top.groupby("courier_id").region_id.shift())
    history = top.loc[changes, keys + ["region_id"]].rename(columns={"order_date": "effective_date"})
    history["end_date"] = history.groupby("courier_id").effective_date.shift(-1)
    return history.reset_index(drop=True), int(ties)


def temporal_join(orders, history):
    links = history.rename(columns={"region_id": "courier_region_id"})
    fact = pd.merge_asof(orders.sort_values("order_date"), links.sort_values("effective_date"),
                         left_on="order_date", right_on="effective_date", by="courier_id")
    if fact.effective_date.isna().any() or (fact.end_date <= fact.order_date).any():
        raise ValueError("SCD2 missing or expired")
    return fact


def grouped(df, key, threshold):
    g = df.assign(over=df.delivery_minutes > threshold).groupby(key)
    result = g.agg(orders=("order_id", "size"), mean_min=("delivery_minutes", "mean"),
                   over=("over", "sum"), rate=("over", "mean"))
    for measure in ("rate", "over"):
        result["rank_" + measure] = result[measure].rank(method="min", ascending=False).astype(int)
    return result


def activity(orders, out):
    history, ties = scd2(orders)
    alternative, _ = scd2(orders, small_first=False)
    latest = history[history.end_date.isna()].set_index("courier_id").region_id
    fact = temporal_join(orders, history).set_index("order_id", drop=False)
    other = temporal_join(orders, alternative).set_index("order_id")
    fact["latest"] = fact.courier_id.map(latest)
    moved = fact.courier_region_id.ne(fact.latest)
    changed_tie = fact.courier_region_id.ne(other.courier_region_id.reindex(fact.index))
    result = {}
    for label, key in (("asof", "courier_region_id"), ("latest", "latest")):
        result[label] = grouped(fact, key, THRESHOLD).rename_axis("region_id")
        result[label]["moved"] = fact.loc[moved, key].value_counts().reindex(result[label].index, fill_value=0)
    delta = result["latest"] - result["asof"]
    rows = result["asof"].add_prefix("asof_").join(result["latest"].add_prefix("latest_"), how="outer")
    rows.join(delta.add_prefix("change_")).to_csv(out / "scd2.csv")
    history.to_csv(out / "history.csv", index=False)
    fact.loc[moved].groupby(["courier_region_id", "latest"]).size().to_csv(out / "moves.csv")
    return dict(couriers=len(latest), versions=len(history), changes=len(history)-len(latest),
                reassigned=int(moved.sum()), order_vs_history=int(fact.region_id.ne(fact.courier_region_id).sum()),
                tied_days=ties, alternative_versions=len(alternative), changed_tie_orders=int(changed_tie.sum()))


def balance(orders):
    start, end = orders.accept_ts.dt.normalize(), orders.delivery_ts.dt.normalize()
    days = pd.date_range(start.min(), end.max(), name="day")
    accepted = start.value_counts().reindex(days, fill_value=0)
    delivered = end.value_counts().reindex(days, fill_value=0)
    return pd.DataFrame(dict(accepted=accepted, delivered=delivered, closing=(accepted - delivered).cumsum()))


def dates(orders, out):
    daily = balance(orders)
    daily["naive"] = (daily.accepted - daily.accepted).cumsum()
    daily["direct"] = [((orders.accept_ts < day + DAY) & (orders.delivery_ts >= day + DAY)).sum()
                       for day in daily.index]
    summary = dict(days=len(daily),
                   cross_day=int((orders.order_date != orders.delivery_ts.dt.normalize()).sum()))
    for mode in ["naive", "closing"]:
        error = (daily[mode] - daily.direct).abs()
        summary[mode] = dict(errors=int(error.ne(0).sum()), matches=int(error.eq(0).sum()),
                             mae=float(error.mean()), maximum=int(error.max()),
                             worst=error[error == error.max()].index.strftime("%Y-%m-%d").tolist()
                             if error.max() else [])
    daily.to_csv(out / "days.csv")
    if summary["closing"]["errors"]:
        raise ValueError("Dual keys do not reconcile with order states")
    return summary


def sensitivity(df, out):
    region, summaries = [], []
    for cohort, data in [("all", df), ("up_to_24h", df[df.delivery_minutes <= 1440])]:
        for threshold in [420, 480, THRESHOLD, 497, 540]:
            table = grouped(data, "region_id", threshold)
            region.append(table.assign(cohort=cohort, threshold=threshold))
            summaries.append(dict(cohort=cohort, threshold=threshold, orders=len(data),
                                  over=int(table.over.sum()), rate=table.over.sum()/len(data),
                                  top3_count="|".join(map(str, table.index[table.rank_over <= 3])),
                                  top3_rate="|".join(map(str, table.index[table.rank_rate <= 3]))))
    pd.concat(region).to_csv(out / "regions.csv")
    pd.DataFrame(summaries).to_csv(out / "thresholds.csv", index=False)
    early = df.accept_ts < "2022-10-01"
    fit = df.loc[early & (df.delivery_ts < "2022-10-01"), "delivery_minutes"]
    return dict(n_accept_pre_oct=int(early.sum()), n_fit=len(fit),
                p90_linear=float(fit.quantile(.90)), over_24h=int((df.delivery_minutes > 1440).sum()))


def run(path, out):
    names = {"SCD2": activity, "Date_Dimension": dates, "Threshold_Sensitivity": sensitivity}
    for key in names:
        (out / key).mkdir(parents=True, exist_ok=False)
    raw = read_source(path)
    if not raw.order_id.is_unique or raw.order_id.str.strip().eq("").any():
        raise ValueError("Invalid order_id")
    valid = clean(parse(raw))
    summary = dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(), pandas=pd.__version__,
                   bronze=len(raw), silver=len(valid), rejected=len(raw)-len(valid))
    for key, experiment in names.items():
        content = json.dumps({**summary, key: experiment(valid, out / key)}, indent=2)
        (out / key / "summary.json").write_text(content, encoding="utf-8")
        print(content)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    run(args.csv, args.out)
