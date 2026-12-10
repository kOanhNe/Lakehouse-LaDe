"""Read delivery operations only at the completed replay cutoff."""
import csv
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path


def load_dispatch(warehouse: Path) -> tuple[str, dict | None]:
    state_path = warehouse / "replay_state.json"
    snapshot_path = warehouse / "dispatch_snapshot.json"
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
        if state["pending_until"] is not None:
            return "RUNNING", None
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
        current = json.loads(state_path.read_text(encoding="utf-8"))
        if current != state:
            return "STALE", None
        if (snapshot["as_of"] != state["cursor"] or snapshot["source_sha256"] != state["source_sha256"]
                or snapshot["timezone"] != state["timezone"] or snapshot.get("delta_root") != state.get("delta_root")):
            return "STALE", None
        if snapshot["scope"] != "historical_replay" or len(snapshot["rows"]) != snapshot["selected_orders"]:
            return "INVALID", None
    except FileNotFoundError:
        return "EMPTY", None
    except (OSError, ValueError, KeyError, TypeError):
        return "INVALID", None
    return "READY", snapshot


def load_lifecycle(warehouse: Path, order_id: str) -> tuple[str, dict | None]:
    status, snapshot = load_dispatch(warehouse)
    if status != "READY":
        return status, None
    if "lifecycle_sha256" not in snapshot:
        return "EMPTY", None
    try:
        raw = (warehouse / "order_lifecycle.csv").read_bytes()
        if sha256(raw).hexdigest() != snapshot["lifecycle_sha256"]:
            return "STALE", None
        orders = csv.DictReader(StringIO(raw.decode("utf-8"), newline=""))
        order = next((row for row in orders if row["order_id"] == order_id), None)
    except FileNotFoundError:
        return "EMPTY", None
    except (OSError, ValueError, KeyError, csv.Error):
        return "INVALID", None
    status, current = load_dispatch(warehouse)
    if status != "READY":
        return status, None
    if current != snapshot:
        return "STALE", None
    return ("READY", order) if order is not None else ("NOT_FOUND", None)
