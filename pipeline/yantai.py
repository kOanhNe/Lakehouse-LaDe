"""Locked regression checks for the registered Yantai CSV only."""
import json
from pathlib import Path

from dashboard.delta_reader import require, sha


def fixed_sample(observed):
    expected = json.loads(Path("config/regression.json").read_bytes())
    require(observed == expected, "Regression mismatch: " + str(observed))


def region_controls(fact, source, threshold):
    details = {}
    for label, limit in [("eligible", 0), ("over", threshold)]:
        sets = [
            set(d.index[(d.region_id == 111) & (d.delivery_minutes > limit)])
            for d in (fact, source)
        ]
        require(sets[0] == sets[1], "region111")
        details[label] = dict(
            count=len(sets[0]), sha256=sha(chr(10).join(sorted(sets[0])).encode())
        )
    return details
