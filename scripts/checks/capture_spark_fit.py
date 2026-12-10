"""Save the fitted Spark baselines for Notebook 04 from one isolated batch run."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import functions as F

from lakehouse import PROJECT_ROOT, baseline
from pipeline.flow import delivery_pipeline


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=PROJECT_ROOT / "reports/v3/refactor/spark-fit",
                        help="New directory for this batch's Spark models and example")
    output = parser.parse_args().output.resolve()
    checksums = output.with_name("spark-fit-checksums.json")
    if checksums.exists():
        raise FileExistsError(checksums)
    output.mkdir(parents=True, exist_ok=False)
    train = baseline.train_spark_baseline

    def capture(fact, train_end, late_threshold_min, *, run_id):
        report, lr, gbt, inputs, defaults = train(fact, train_end, late_threshold_min, run_id=run_id)
        scored = gbt.transform(lr.transform(inputs))
        row = (scored.withColumn("query_local", F.col("accept_ts").cast("string"))
               .orderBy("accept_ts", "order_id").first())
        names, vectors = {}, {}
        for column in ("features_lr", "features_gbt"):
            attributes = scored.schema[column].metadata["ml_attr"]["attrs"]
            ordered = sorted((item for group in attributes.values() for item in group),
                             key=lambda item: item["idx"])
            names[column] = [item["name"] for item in ordered]
            vectors[column] = row[column].toArray().tolist()
        lr.save((output / "lr").as_uri())
        gbt.save((output / "gbt").as_uri())
        example = {
            "run_id": run_id, "train_end": train_end, "order_id": row.order_id,
            "courier_id": row.courier_id, "accept_ts": row.query_local, "actual": row.delivery_minutes,
            "aoi_type": row.aoi_type_str, "region": row.region_str,
            "aoi_idx": row.aoi_idx, "region_idx": row.region_idx, "fill_values": defaults,
            "names": names, "vectors": vectors, "p_lr": row.p_lr, "p_gbt": row.p_gbt,
            "gbt_trees": gbt.getNumTrees, "lr_intercept": lr.intercept,
            "lr_coefficients": lr.coefficients.toArray().tolist(),
        }
        (output / "example.json").write_text(json.dumps(example, indent=2) + "\n", encoding="utf-8")
        return report, lr, gbt, inputs, defaults

    with patch.object(baseline, "train_spark_baseline", capture):
        result = delivery_pipeline()
    example = json.loads((output / "example.json").read_bytes())
    if example["run_id"] != result["run_id"]:
        raise ValueError("Captured Spark example and completed batch have different run IDs")
    hashes = {path.relative_to(output).as_posix(): sha256(path.read_bytes()).hexdigest()
              for path in sorted(output.rglob("*")) if path.is_file() and path.suffix != ".crc"}
    with checksums.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(hashes, indent=2) + "\n")
    print(f"Batch {result['run_id']}: {output} ({len(hashes)} files checked)")
    print(f"SHA-256 manifest: {checksums}")


if __name__ == "__main__":
    main()
