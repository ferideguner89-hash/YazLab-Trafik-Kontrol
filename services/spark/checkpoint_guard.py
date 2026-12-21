import hashlib
import json
import os
import uuid

from pathlib import Path


MANIFEST_FILENAME = "config_manifest.json"
MANIFEST_VERSION = 1


class CheckpointCompatibilityError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise CheckpointCompatibilityError(message)


def canonical_json(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def calculate_fingerprint(configuration):
    payload = canonical_json(
        configuration
    ).encode("utf-8")

    return hashlib.sha256(
        payload
    ).hexdigest()


def normalize_lane_mapping(mapping):
    return {
        junction_id: sorted(lanes)
        for junction_id, lanes
        in sorted(mapping.items())
    }


def build_compatibility_config(
    config,
    network_config,
    window_config,
):
    kafka_config = config["kafka"]
    spark_config = config["spark"]
    metrics_config = config["metrics"]

    bootstrap_servers = os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS",
        kafka_config["bootstrap_servers"],
    )

    return {
        "network": {
            "measurement_lanes": (
                normalize_lane_mapping(
                    network_config[
                        "measurement_lanes"
                    ]
                )
            ),
            "approach_lanes": (
                normalize_lane_mapping(
                    network_config[
                        "approach_lanes"
                    ]
                )
            ),
        },
        "window": {
            "sample_interval_s": (
                window_config[
                    "sample_interval_s"
                ]
            ),
            "window_size_s": (
                window_config[
                    "window_size_s"
                ]
            ),
            "expected_snapshot_count": (
                window_config[
                    "expected_snapshot_count"
                ]
            ),
        },
        "metrics": {
            "input_schema_version": (
                metrics_config[
                    "input_schema_version"
                ]
            ),
            "output_schema_version": (
                metrics_config[
                    "output_schema_version"
                ]
            ),
            "publish_incomplete_windows": (
                metrics_config[
                    "publish_incomplete_windows"
                ]
            ),
        },
        "kafka": {
            "bootstrap_servers": (
                bootstrap_servers
            ),
            "input_topic": (
                kafka_config["input_topic"]
            ),
            "output_topic": (
                kafka_config["output_topic"]
            ),
        },
        "spark": {
            "timezone": (
                spark_config["timezone"]
            ),
        },
    }


def resolve_state_paths(config):
    checkpoint_path = Path(
        config["spark"][
            "checkpoint_location"
        ]
    ).resolve()

    state_path = Path(
        config["spark"][
            "state_location"
        ]
    ).resolve()

    require(
        checkpoint_path != state_path,
        "Checkpoint and state directories "
        "must be different",
    )

    require(
        checkpoint_path not in state_path.parents
        and state_path not in checkpoint_path.parents,
        "Checkpoint and state directories "
        "must not contain each other",
    )

    return checkpoint_path, state_path


def directory_status(path):
    if not path.exists():
        return "empty"

    require(
        path.is_dir(),
        f"Expected directory: {path}",
    )

    manifest_path = (
        path / MANIFEST_FILENAME
    )

    if manifest_path.exists():
        require(
            manifest_path.is_file(),
            f"Invalid manifest path: "
            f"{manifest_path}",
        )

        return "managed"

    if any(path.iterdir()):
        return "legacy"

    return "empty"


def read_manifest(path):
    manifest_path = (
        path / MANIFEST_FILENAME
    )

    try:
        with manifest_path.open(
            "r",
            encoding="utf-8",
        ) as file:
            manifest = json.load(file)

    except (
        OSError,
        ValueError,
    ) as error:
        raise CheckpointCompatibilityError(
            f"Cannot read checkpoint manifest: "
            f"{manifest_path}"
        ) from error

    require(
        isinstance(manifest, dict),
        f"Invalid manifest object: "
        f"{manifest_path}",
    )

    return manifest


def create_manifest(
    configuration,
    checkpoint_path,
    state_path,
):
    return {
        "manifest_version": MANIFEST_VERSION,
        "pair_id": str(uuid.uuid4()),
        "config_sha256": (
            calculate_fingerprint(
                configuration
            )
        ),
        "configuration": configuration,
        "checkpoint_location": (
            str(checkpoint_path)
        ),
        "state_location": str(state_path),
    }


def validate_manifest(
    manifest,
    configuration,
    checkpoint_path,
    state_path,
):
    required_fields = {
        "manifest_version",
        "pair_id",
        "config_sha256",
        "configuration",
        "checkpoint_location",
        "state_location",
    }

    require(
        set(manifest) == required_fields,
        "Invalid checkpoint manifest fields",
    )

    require(
        type(manifest["manifest_version"]) is int
        and manifest["manifest_version"]
        == MANIFEST_VERSION,
        "Unsupported checkpoint manifest version",
    )

    try:
        uuid.UUID(manifest["pair_id"])

    except (
        ValueError,
        TypeError,
        AttributeError,
    ) as error:
        raise CheckpointCompatibilityError(
            "Invalid checkpoint pair ID"
        ) from error

    require(
        isinstance(
            manifest["configuration"],
            dict,
        ),
        "Invalid stored configuration",
    )

    try:
        stored_fingerprint = (
            calculate_fingerprint(
                manifest["configuration"]
            )
        )

    except (
        ValueError,
        TypeError,
    ) as error:
        raise CheckpointCompatibilityError(
            "Invalid stored configuration data"
        ) from error

    require(
        manifest["config_sha256"]
        == stored_fingerprint,
        "Stored configuration fingerprint "
        "does not match manifest contents",
    )

    expected_fingerprint = (
        calculate_fingerprint(
            configuration
        )
    )

    require(
        stored_fingerprint
        == expected_fingerprint,
        "Checkpoint configuration mismatch. "
        "Use a new checkpoint/state pair "
        "and new run IDs.",
    )

    require(
        manifest["checkpoint_location"]
        == str(checkpoint_path),
        "Checkpoint directory mismatch",
    )

    require(
        manifest["state_location"]
        == str(state_path),
        "State directory mismatch",
    )


def write_new_manifest(path, manifest):
    path.mkdir(
        parents=True,
        exist_ok=True,
    )

    require(
        not any(path.iterdir()),
        f"Directory is no longer empty: "
        f"{path}",
    )

    manifest_path = (
        path / MANIFEST_FILENAME
    )

    try:
        with manifest_path.open(
            "x",
            encoding="utf-8",
        ) as file:
            json.dump(
                manifest,
                file,
                indent=2,
                sort_keys=True,
                ensure_ascii=False,
                allow_nan=False,
            )

            file.write("\n")
            file.flush()

            os.fsync(file.fileno())

    except OSError as error:
        raise CheckpointCompatibilityError(
            f"Cannot create checkpoint manifest: "
            f"{manifest_path}"
        ) from error


def ensure_checkpoint_compatibility(
    config,
    network_config,
    window_config,
):
    configuration = (
        build_compatibility_config(
            config,
            network_config,
            window_config,
        )
    )

    checkpoint_path, state_path = (
        resolve_state_paths(config)
    )

    checkpoint_status = (
        directory_status(checkpoint_path)
    )

    state_status = (
        directory_status(state_path)
    )

    require(
        checkpoint_status != "legacy"
        and state_status != "legacy",
        "Existing checkpoint/state directory "
        "has no compatibility manifest. "
        "Preserve existing data and configure "
        "a new empty directory pair.",
    )

    require(
        checkpoint_status == state_status,
        "Checkpoint and state directories "
        "are not a compatible pair",
    )

    if checkpoint_status == "empty":
        manifest = create_manifest(
            configuration,
            checkpoint_path,
            state_path,
        )

        write_new_manifest(
            checkpoint_path,
            manifest,
        )

        write_new_manifest(
            state_path,
            manifest,
        )

        return {
            "status": "initialized",
            "pair_id": manifest["pair_id"],
            "config_sha256": (
                manifest["config_sha256"]
            ),
        }

    checkpoint_manifest = (
        read_manifest(checkpoint_path)
    )

    state_manifest = (
        read_manifest(state_path)
    )

    validate_manifest(
        checkpoint_manifest,
        configuration,
        checkpoint_path,
        state_path,
    )

    validate_manifest(
        state_manifest,
        configuration,
        checkpoint_path,
        state_path,
    )

    require(
        checkpoint_manifest == state_manifest,
        "Checkpoint and state manifests "
        "do not match",
    )

    return {
        "status": "verified",
        "pair_id": (
            checkpoint_manifest["pair_id"]
        ),
        "config_sha256": (
            checkpoint_manifest[
                "config_sha256"
            ]
        ),
    }