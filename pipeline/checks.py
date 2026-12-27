"""Independent pandas controls for the registered Yantai cohort."""

from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
from dashboard.delta_reader import download_models, require, ML


def derive(raw):
    d = raw.copy()
    for name in ("region_id", "courier_id", "aoi_id", "aoi_type"):
        d[name] = d[name].astype("int64")
    for event in ("accept", "delivery"):
        ts = pd.to_datetime("2022-" + d[event + "_time"], format="%Y-%m-%d %H:%M:%S")
        d[event + "_ts"] = ts
        d[event + "_date_key"] = ts.dt.strftime("%Y%m%d").astype(int)
    d["delivery_minutes"] = (d.delivery_ts - d.accept_ts).dt.total_seconds() / 60
    d["day_gap"] = (d.delivery_ts.dt.normalize() - d.accept_ts.dt.normalize()).dt.days
    d["order_date"] = d.accept_ts.dt.date
    lat, lng, alt, aln = (
        pd.to_numeric(d[c], errors="coerce")
        for c in ["lat", "lng", "accept_gps_lat", "accept_gps_lng"]
    )
    ok = (
        lat.abs().le(90)
        & lng.abs().le(180)
        & alt.abs().le(90)
        & aln.abs().le(180)
        & (lat.abs() + lng.abs()).gt(0)
        & (alt.abs() + aln.abs()).gt(0)
    )
    a = np.sin(np.deg2rad(alt - lat) / 2) ** 2
    b = (
        np.cos(np.deg2rad(lat))
        * np.cos(np.deg2rad(alt))
        * np.sin(np.deg2rad(aln - lng) / 2) ** 2
    )
    d["distance_km"] = (12742 * np.arcsin(np.sqrt(np.clip(a + b, 0, 1)))).where(ok)
    return d


def activity(d):
    keys = ["courier_id", "order_date"]
    daily = d.groupby(keys + ["region_id"]).size().rename("n").reset_index()
    daily = daily.sort_values(
        keys + ["n", "region_id"], ascending=[True, True, False, True]
    ).drop_duplicates(keys)
    changes = daily.region_id.ne(daily.groupby("courier_id").region_id.shift())
    daily["courier_sk"] = changes.cumsum()
    daily = daily.rename(columns={"region_id": "courier_region_id"})
    ref = d.join(
        daily.set_index(keys)[["courier_region_id", "courier_sk"]],
        on=keys,
        validate="m:1",
    )
    latest = daily.groupby("courier_id").courier_region_id.last()
    return ref, latest


def ml_checks(m, get, s3, source):
    from eta.artifacts import infer
    from eta.dataset import FEATURES

    frames = {n: get(n) for n in ML}
    for name, frame in frames.items():
        require(
            frame.run_id.eq(m["run_id"]).all()
            and frame.model_sha256.eq(m["models"]["summary.json"]).all(),
            name,
        )
    state = frames["state"].set_index("order_id", verify_integrity=True).sort_index()
    predictions = frames["predictions"]
    metrics = frames["metrics"].set_index("configuration", verify_integrity=True)
    cohort = source[
        source.accept_ts.between("2022-09-13", "2022-09-25", inclusive="left")
    ]
    require(
        state.index.equals(cohort.index)
        and pd.to_datetime(state.query_ts).eq(cohort.accept_ts).all(),
        "F3 keys",
    )
    require(
        m["ml"]["features"] == list(FEATURES) and state[FEATURES].shape[1] == 21,
        "features",
    )
    valid = cohort.delivery_minutes.gt(0)
    with TemporaryDirectory() as folder:
        download_models(s3, m, Path(folder))
        predicted = infer(Path(folder), state.reset_index()).set_axis(state.index)
    configurations = {"median", "quantile"}
    if m["schema_version"] == 2:
        configurations.update({"linear", "forest", "lightgbm", "quantile_raw"})
    require(
        set(predictions.configuration) == set(metrics.index) == configurations,
        "configuration",
    )
    for key, rows in predictions.groupby("configuration"):
        p = rows.set_index("order_id", verify_integrity=True).sort_index()
        require(
            p.index.equals(state.index)
            and p.evaluation_eligible.eq(valid).all()
            and p.experiment_id.eq(m["ml"]["experiment_id"]).all(),
            "evaluation",
        )
        np.testing.assert_allclose(
            predicted[key], p.predicted_minutes, atol=1e-8, rtol=0
        )
        np.testing.assert_allclose(
            p.actual_minutes[valid], cohort.delivery_minutes[valid]
        )
        require(p.loc[~valid, ["actual_minutes", "absolute_error"]].isna().all().all(), "unscored labels")
        require(metrics.at[key, "n"] == int(valid.sum()), "evaluation size")
        if key == "quantile":
            for bound in ("lower", "upper"):
                np.testing.assert_allclose(predicted[bound], p[bound], atol=1e-8, rtol=0)
            require((p.lower.le(p.predicted_minutes) & p.upper.ge(p.predicted_minutes)).all(), "interval")
        e = (p.predicted_minutes[valid] - cohort.delivery_minutes[valid]).abs()
        np.testing.assert_allclose(p.absolute_error[valid], e, atol=1e-8, rtol=0)
        for metric, value in dict(
            mae=e.mean(),
            rmse=np.sqrt((e**2).mean()),
            medae=e.median(),
            acc30_pct=e.le(30).mean() * 100,
            acc60_pct=e.le(60).mean() * 100,
        ).items():
            np.testing.assert_allclose(
                metrics.loc[key, metric], value, atol=1e-8, rtol=0
            )
    return dict(
        features=len(FEATURES), candidates=len(cohort), evaluation=int(valid.sum())
    )
