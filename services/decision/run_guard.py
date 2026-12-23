import os

from pathlib import Path
from .decision_engine import canonical_uuid, utc_now


def claim_active_run(config):
    control = config["control"]

    if not control["enabled"]:
        return None

    run_id = control["active_run_id"]

    if not canonical_uuid(run_id):
        raise ValueError("Invalid active run UUID")

    state_dir = os.getenv("DECISION_STATE_DIR")

    if not state_dir:
        raise RuntimeError(
            "Enabled control requires DECISION_STATE_DIR"
        )

    root = Path(state_dir)
    root.mkdir(parents=True, exist_ok=True)

    marker = root / f"{run_id}.started"

    try:
        with marker.open("x", encoding="utf-8") as file:
            file.write(
                f"run_id={run_id}\n"
                f"started_at_utc={utc_now()}\n"
            )
            file.flush()
            os.fsync(file.fileno())

    except FileExistsError as error:
        raise RuntimeError(
            f"Active run already started: {run_id}. "
            "Restarting an active run is unsafe. "
            "Start a new simulation with a new run UUID."
        ) from error

    return marker
