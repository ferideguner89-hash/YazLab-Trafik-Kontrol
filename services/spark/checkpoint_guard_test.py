import copy
import tempfile
import unittest
from pathlib import Path

from checkpoint_guard import (
    ensure_checkpoint_compatibility,
)

from spark_config import (
    load_streaming_config,
    load_network_config,
    validate_window_config,
)


class CheckpointGuardTests(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.checkpoint_path = (
            self.root / "spark_checkpoint"
        )

        self.state_path = (
            self.root / "window_state"
        )

        self.config = copy.deepcopy(
            load_streaming_config()
        )

        self.config["spark"]["checkpoint_location"] = str(
            self.checkpoint_path
        )

        self.config["spark"]["state_location"] = str(
            self.state_path
        )

        self.network_config = load_network_config()

        self.window_config = validate_window_config(
            self.config["metrics"]
        )

    def ensure(self, config=None, network_config=None,
               window_config=None):

        return ensure_checkpoint_compatibility(
            self.config if config is None else config,
            self.network_config
            if network_config is None
            else network_config,
            self.window_config
            if window_config is None
            else window_config,
        )

    def directory_contents(self, path):
        return {
            str(file.relative_to(path)): file.read_bytes()
            for file in path.rglob("*")
            if file.is_file()
        }

    def assert_rejected(self, config=None,
                        network_config=None,
                        window_config=None):

        with self.assertRaises(
            (RuntimeError, ValueError)
        ):
            self.ensure(
                config=config,
                network_config=network_config,
                window_config=window_config,
            )

    def test_01_initialize_new_directories(self):
        result = self.ensure()

        self.assertEqual(
            result["status"],
            "initialized",
        )

        self.assertTrue(
            self.checkpoint_path.is_dir()
        )

        self.assertTrue(
            self.state_path.is_dir()
        )

        self.assertTrue(result["pair_id"])

        self.assertEqual(
            len(result["config_sha256"]),
            64,
        )

        self.assertTrue(
            self.directory_contents(
                self.checkpoint_path
            )
        )

        self.assertTrue(
            self.directory_contents(
                self.state_path
            )
        )

    def test_02_restart_same_configuration(self):
        first = self.ensure()
        second = self.ensure()

        self.assertEqual(
            second["status"],
            "verified",
        )

        self.assertEqual(
            first["pair_id"],
            second["pair_id"],
        )

        self.assertEqual(
            first["config_sha256"],
            second["config_sha256"],
        )

    def test_03_changed_input_topic_rejected(self):
        self.ensure()

        changed = copy.deepcopy(self.config)

        changed["kafka"]["input_topic"] = (
            "traffic.raw.changed"
        )

        self.assert_rejected(config=changed)

    def test_04_changed_output_topic_rejected(self):
        self.ensure()

        changed = copy.deepcopy(self.config)

        changed["kafka"]["output_topic"] = (
            "traffic.metrics.changed"
        )

        self.assert_rejected(config=changed)

    def test_05_changed_window_rejected(self):
        self.ensure()

        changed = copy.deepcopy(self.config)

        changed["metrics"]["window_size_s"] = 60

        changed_window = validate_window_config(
            changed["metrics"]
        )

        self.assert_rejected(
            config=changed,
            window_config=changed_window,
        )

    def test_06_changed_measurement_lanes_rejected(self):
        self.ensure()

        changed = copy.deepcopy(
            self.network_config
        )

        junction_id = next(
            iter(changed["measurement_lanes"])
        )

        changed["measurement_lanes"][junction_id] = [
            *changed["measurement_lanes"][junction_id],
            "test_extra_lane_0",
        ]

        self.assert_rejected(
            network_config=changed,
        )

    def test_07_legacy_checkpoint_rejected(self):
        self.checkpoint_path.mkdir()

        legacy_file = (
            self.checkpoint_path / "metadata"
        )

        legacy_file.write_text(
            "legacy checkpoint data",
            encoding="utf-8",
        )

        self.assert_rejected()

        self.assertEqual(
            legacy_file.read_text(
                encoding="utf-8"
            ),
            "legacy checkpoint data",
        )

    def test_08_legacy_state_rejected(self):
        self.state_path.mkdir()

        legacy_file = (
            self.state_path / "window_state.db"
        )

        legacy_file.write_bytes(
            b"legacy state data"
        )

        self.assert_rejected()

        self.assertEqual(
            legacy_file.read_bytes(),
            b"legacy state data",
        )

    def test_09_same_directory_rejected(self):
        changed = copy.deepcopy(self.config)

        changed["spark"]["state_location"] = str(
            self.checkpoint_path
        )

        self.assert_rejected(config=changed)

    def test_10_nested_directories_rejected(self):
        changed = copy.deepcopy(self.config)

        changed["spark"]["state_location"] = str(
            self.checkpoint_path / "nested_state"
        )

        self.assert_rejected(config=changed)

    def test_11_rejection_preserves_existing_files(self):
        self.ensure()

        before_checkpoint = self.directory_contents(
            self.checkpoint_path
        )

        before_state = self.directory_contents(
            self.state_path
        )

        changed = copy.deepcopy(self.config)

        changed["kafka"]["input_topic"] = (
            "incompatible.topic"
        )

        self.assert_rejected(config=changed)

        self.assertEqual(
            before_checkpoint,
            self.directory_contents(
                self.checkpoint_path
            ),
        )

        self.assertEqual(
            before_state,
            self.directory_contents(
                self.state_path
            ),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)