"""Read the candidate via the same delta-rs path as the dashboard, before publication."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
from dashboard.delta_reader import AGG, client, load, read, require, sha, validate
from lakehouse.config import SOURCE_COLUMNS
from pipeline.checks import activity, derive, fixed_sample, ml_checks
from decimal import Decimal, ROUND_HALF_UP


def ids(frame):
    require(
        frame.order_id.notna().all()
        and frame.order_id.astype(str).str.strip().ne("").all(),
        "order key",
    )
    return (
        frame.assign(order_id=frame.order_id.astype(str))
        .set_index("order_id", verify_integrity=True)
        .sort_index()
    )


def fields(fact, src, dims):
    require(fact.index.equals(src.index), "fact keys")
    for name in ["region", "aoi"]:
        dim = dims["dim_" + name].sort_values(name + "_id")
        natural = name + "_id"
        sk = name + "_sk"
        require(
            dim[sk].tolist() == list(range(1, len(dim) + 1))
            and fact[natural].eq(src[natural]).all(),
            name,
        )
        expected = src[natural].map(dim.set_index(natural, verify_integrity=True)[sk])
        require(expected.eq(fact[sk]).all(), sk)
    dates = dims["dim_date"].set_index("date_key", verify_integrity=True)
    for kind in ["accept", "delivery"]:
        key = fact[kind + "_date_key"]
        stamp = src[kind + "_ts"]
        require(
            key.eq(stamp.dt.strftime("%Y%m%d").astype(int)).all()
            and key.map(dates.full_date).eq(stamp.dt.date).all(),
            kind,
        )
    require(
        sorted(dims["dim_hour"].hour_key) == list(range(24))
        and fact.accept_hour_key.eq(src.accept_ts.dt.hour).all(),
        "hour",
    )
    h = dims["dim_courier"].sort_values(["courier_id", "effective_date"])
    require(h.courier_sk.is_unique and not h.courier_sk.isna().any(), "courier keys")
    end = h.groupby("courier_id").effective_date.shift(-1)
    require(
        h.is_active.eq(end.isna()).all()
        and h.end_date.eq(end.fillna(__import__("datetime").date.max)).all()
        and (h.effective_date < h.end_date).all(),
        "SCD intervals",
    )
    counts = (
        src.groupby(["courier_id", src.accept_ts.dt.date, "region_id"])
        .size()
        .rename("n")
        .reset_index()
    )
    principal = counts.sort_values(
        ["n", "region_id"], ascending=[False, True]
    ).drop_duplicates(["courier_id", "accept_ts"])
    preferred = principal.set_index(["courier_id", "accept_ts"]).region_id
    keys = pd.MultiIndex.from_arrays([src.courier_id, src.accept_ts.dt.date])
    matched = h.set_index("courier_sk").reindex(fact.courier_sk).set_axis(fact.index)
    require(
        matched.courier_id.eq(src.courier_id).all()
        and fact.courier_id.eq(src.courier_id).all()
        and matched.effective_date.le(src.accept_ts.dt.date).all()
        and matched.end_date.gt(src.accept_ts.dt.date).all()
        and matched.region_id.eq(fact.courier_region_id).all()
        and np.array_equal(matched.region_id, preferred.reindex(keys)),
        "courier as of",
    )


def check_aggregates(get, fact, current, late):
    fact["accept_hour"] = fact.accept_ts.dt.hour
    fact["bucket"] = (
        pd.cut(
            fact.delivery_minutes,
            [-np.inf, 60, 120, 240, 360, 480, 720, 1440, np.inf],
            labels=False,
        )
        + 1
    )

    def rounded(x, n=2):
        return float(
            Decimal(str(x)).quantize(Decimal(1).scaleb(-n), rounding=ROUND_HALF_UP)
        )

    out = {}
    for name in AGG:
        df = get(name)
        keys = [
            k
            for k in ("region_id", "order_date", "accept_hour", "courier_id", "bucket")
            if k in df
        ]
        groups = (
            fact.groupby(keys if len(keys) > 1 else keys[0], sort=False)
            if keys
            else None
        )
        if name == "agg_daily_balance":
            require(not df.date_key.duplicated().any(), name)
            for row in df.itertuples():
                require(
                    row.accepted == (fact.accept_date_key == row.date_key).sum(), name
                )
                require(
                    row.delivered == (fact.delivery_date_key == row.date_key).sum(),
                    name,
                )
                require(
                    row.opening
                    == (
                        (fact.accept_date_key < row.date_key)
                        & (fact.delivery_date_key >= row.date_key)
                    ).sum(),
                    name,
                )
                require(
                    row.closing
                    == (
                        (fact.accept_date_key <= row.date_key)
                        & (fact.delivery_date_key > row.date_key)
                    ).sum(),
                    name,
                )
        else:
            if keys:
                require(len(df) == len(groups) and not df.duplicated(keys).any(), name)
            for row in df.to_dict("records"):
                ids = tuple(row[k] for k in keys)
                f = groups.get_group(ids if len(keys) > 1 else ids[0]) if keys else fact
                if row.get("cohort") == "up_to_24h":
                    f = f[f.delivery_minutes <= 1440]
                v = f.delivery_minutes
                test = {
                    "total_orders": lambda: len(f),
                    "couriers": lambda: f.courier_id.nunique(),
                    "active_couriers": lambda: f.courier_id.nunique(),
                    "regions": lambda: f.region_id.nunique(),
                    "avg_delivery_minutes": lambda: rounded(v.mean()),
                    "avg_distance_km": lambda: rounded(f.distance_km.mean()),
                    "median_delivery_minutes": lambda: v.median(),
                    "max_delivery_minutes": lambda: v.max(),
                    "p90_delivery_minutes": lambda: rounded(v.quantile(0.9)),
                    "over_threshold": lambda: v.gt(late).sum(),
                    "late_rate": lambda: v.gt(late).mean(),
                    "over_24h": lambda: v.gt(1440).sum(),
                    "over_24h_rate": lambda: rounded(v.gt(1440).mean(), 4),
                    "median_up_to_24h": lambda: v[v <= 1440].median(),
                    "late_threshold_min": lambda: late,
                    "main_region_id": lambda: f.region_id.mode().min(),
                    "mean_min": lambda: v.mean(),
                    "median_min": lambda: v.median(),
                    "p90_min": lambda: v.quantile(0.9),
                    "cross_day": lambda: f.day_gap.gt(0).sum(),
                    "versions": lambda: f.courier_sk.nunique(),
                    "reassigned": lambda: f.courier_region_id.ne(
                        f.courier_id.map(current)
                    ).sum(),
                    "order_vs_history": lambda: f.courier_region_id.ne(
                        f.region_id
                    ).sum(),
                }
                for c in set(row) - set(keys) - {"cohort"}:
                    value = test[c]()
                    require(
                        np.isclose(row[c], value, atol=1e-8, rtol=0, equal_nan=True),
                        str((name, ids, c, row[c], value)),
                    )
        out[name] = len(df)
        print(name, len(df), flush=True)
    return out


def verify(m: dict) -> dict:
    validate(m, candidate=True)
    s3 = client()

    def get(name):
        print("VERIFY", name, flush=True)
        return load(s3, m["tables"][name])

    path = Path("/input/delivery_yt.csv")
    require(sha(path.read_bytes()) == m["source_sha256"], "source bytes")
    read(s3, m["source_uri"].split("/", 3)[3], m["source_sha256"])
    raw = ids(pd.read_csv(path, dtype=str, keep_default_na=False))
    bronze = ids(get("bronze"))
    pd.testing.assert_frame_equal(raw, bronze[raw.columns].fillna(""))
    require(
        bronze.run_id.eq(m["run_id"]).all()
        and bronze.source_sha256.eq(m["source_sha256"]).all(),
        "metadata",
    )
    del bronze
    source = derive(raw)
    del raw
    valid = source.delivery_minutes.gt(0)
    rejected = ids(get("rejected"))
    require(
        rejected.index.equals(source[~valid].index)
        and rejected.reject_reason.eq("non_positive_duration").all(),
        "rejects",
    )
    silver = ids(get("silver"))
    require(silver.index.equals(source[valid].index), "partition")
    np.testing.assert_array_equal(
        silver.delivery_minutes, source[valid].delivery_minutes
    )
    del silver
    events = ids(get("replay"))
    require(events.index.equals(source.index), "timeline")
    for col in [
        "accept_time",
        "delivery_time",
        "region_id",
        "aoi_id",
        "aoi_type",
        "courier_id",
    ]:
        require(
            events[col].astype(str).eq(source[col].astype(str)).all(), "replay " + col
        )
    del events
    fact = ids(get("fact"))
    ref, current = activity(source[valid])
    fields(fact, ref, {n: get(n) for n in m["tables"] if n.startswith("dim_")})
    np.testing.assert_array_equal(fact.delivery_minutes, ref.delivery_minutes)
    np.testing.assert_allclose(
        fact.distance_km, ref.distance_km, rtol=0, atol=1e-8, equal_nan=True
    )
    days = (
        int((ref.delivery_ts.max().normalize() - ref.accept_ts.min().normalize()).days)
        + 1
    )
    observed = dict(
        bronze=len(source),
        columns=len(SOURCE_COLUMNS),
        silver=len(ref),
        zero=int(source.delivery_minutes.eq(0).sum()),
        fact=len(fact),
        cross_day=int(ref.day_gap.gt(0).sum()),
        over_24h=int(ref.delivery_minutes.gt(1440).sum()),
        over_threshold=int(ref.delivery_minutes.gt(m["threshold"]).sum()),
        couriers=len(current),
        versions=ref.courier_sk.nunique(),
        reassigned=int(ref.courier_region_id.ne(ref.courier_id.map(current)).sum()),
        days=days,
    )
    details = {"rejects": rejected.reject_reason.value_counts().to_dict()}
    for label, limit in [("eligible", 0), ("over", m["threshold"])]:
        sets = [
            set(d.index[(d.region_id == 111) & (d.delivery_minutes > limit)])
            for d in (fact, source)
        ]
        require(sets[0] == sets[1], "region111")
        details[label] = dict(
            count=len(sets[0]), sha256=sha(chr(10).join(sorted(sets[0])).encode())
        )
    del fact
    details["aggregates"] = check_aggregates(get, ref, current, m["threshold"])
    require(details["aggregates"]["agg_daily_balance"] == days, "date coverage")
    del ref
    observed.update(ml_checks(m, get, s3, source))
    fixed_sample(observed)
    return dict(**details, observed=observed, passed=True)
