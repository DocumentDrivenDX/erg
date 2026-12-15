"""Generated ClickHouse units, permissions, and upgrade/rollback plans. No host install."""

import json
import os
import stat
import tempfile
import unittest
from pathlib import Path

from erg import cli, hub_install, hub_service

DIGEST = "ab" * 32
IMAGE = "clickhouse/clickhouse-server:24.8@sha256:" + DIGEST
OTHER = "clickhouse/clickhouse-server:24.8@sha256:" + ("cd" * 32)
LOG_TABLES = (
    "query_log",
    "query_thread_log",
    "query_views_log",
    "part_log",
    "metric_log",
    "asynchronous_metric_log",
    "trace_log",
    "text_log",
    "session_log",
    "processors_profile_log",
    "opentelemetry_span_log",
    "error_log",
    "crash_log",
)


def _mode(path):
    return stat.S_IMODE(path.stat().st_mode)


class HubInstallTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "erg-hub"
        self.systemd = Path(temp.name) / "systemd"
        self.quadlet = Path(temp.name) / "quadlet"
        self.venv = Path(temp.name) / "venv-1"
        self.venv2 = Path(temp.name) / "venv-2"

    def install(self, **kwargs):
        options = dict(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            image=IMAGE,
            venv=self.venv,
            uid=1000,
            gid=1000,
        )
        options.update(kwargs)
        return hub_install.install(**options)

    def test_podman_install_writes_private_config_and_loopback_units(self):
        result = self.install()
        self.assertEqual(result["executed"], [])
        self.assertIn("systemctl --user daemon-reload", result["not_run"])
        self.assertIn("systemctl --user enable --now erg-clickhouse.service", result["not_run"])
        self.assertIn("systemctl --user enable --now erg-hub.service", result["not_run"])
        self.assertTrue(
            any(item.startswith("loginctl enable-linger ") for item in result["not_run"])
        )
        clickhouse = self.root / "clickhouse"
        for name in ("data", "logs", "backups", "config.d", "users.d"):
            path = clickhouse / name
            self.assertTrue(path.is_dir(), name)
            self.assertEqual(_mode(path), 0o700, name)
        self.assertEqual(_mode(clickhouse), 0o700)
        no_logs = (clickhouse / "config.d" / "no-logs.xml").read_text()
        self.assertIn("<max_server_memory_usage>1150000000</max_server_memory_usage>", no_logs)
        self.assertIn("<mark_cache_size>67108864</mark_cache_size>", no_logs)
        self.assertIn("<uncompressed_cache_size>0</uncompressed_cache_size>", no_logs)
        for table in LOG_TABLES:
            self.assertIn('<%s remove="1"/>' % table, no_logs)
        backups = (clickhouse / "config.d" / "backups.xml").read_text()
        self.assertIn("<path>/backups/</path>", backups)
        self.assertIn("<allowed_disk>backups</allowed_disk>", backups)
        users = (clickhouse / "users.d" / "loopback.xml").read_text()
        self.assertIn("<ip>::/0</ip>", users)
        self.assertIn("<access_management>1</access_management>", users)
        for path in (
            clickhouse / "config.d" / "no-logs.xml",
            clickhouse / "config.d" / "backups.xml",
            clickhouse / "users.d" / "loopback.xml",
            self.root / "install-state.json",
        ):
            self.assertEqual(_mode(path), 0o600, path.name)
        unit = (self.quadlet / "erg-clickhouse.container").read_text()
        self.assertIn("Image=" + IMAGE, unit)
        self.assertIn("User=1000:1000", unit)
        self.assertIn("PublishPort=127.0.0.1:18123:8123", unit)
        self.assertIn("MemoryMax=1350M", unit)
        self.assertIn("CPUQuota=50%", unit)
        self.assertNotIn("0.0.0.0", unit)
        self.assertFalse((self.systemd / "erg-clickhouse.service").exists())
        hub = (self.systemd / "erg-hub.service").read_text()
        slice_text = (self.systemd / "erg-hub.slice").read_text()
        self.assertIn("MemoryMax=186M", hub)
        self.assertIn("Slice=erg-hub.slice", hub)
        self.assertIn(str(self.venv), hub)
        self.assertIn("MemoryMax=1536M", slice_text)
        self.assertIn("CPUQuota=50%", slice_text)
        self.assertEqual(_mode(self.quadlet / "erg-clickhouse.container"), 0o600)
        self.assertEqual(_mode(self.systemd / "erg-hub.service"), 0o600)
        self.assertEqual(_mode(self.systemd / "erg-hub.slice"), 0o600)
        state = json.loads((self.root / "install-state.json").read_text())
        self.assertEqual(state["image"], IMAGE)
        self.assertEqual(state["runtime"], "podman")
        self.assertIsNone(state["clickhouse_url"])

    def test_docker_unit_publishes_only_loopback(self):
        self.install(runtime="docker")
        unit = (self.systemd / "erg-clickhouse.service").read_text()
        self.assertIn("127.0.0.1:18123:8123", unit)
        self.assertIn("--user 1000:1000", unit)
        self.assertIn("MemoryMax=1350M", unit)
        self.assertIn("CPUQuota=50%", unit)
        self.assertIn(IMAGE, unit)
        self.assertNotIn("0.0.0.0", unit)
        self.assertFalse((self.quadlet / "erg-clickhouse.container").exists())

    def test_image_without_a_digest_is_refused(self):
        with self.assertRaises(ValueError):
            self.install(image="clickhouse/clickhouse-server:24.8")
        self.assertFalse(self.root.exists())

    def test_clickhouse_url_skips_the_container_and_rejects_a_public_address(self):
        with self.assertRaises(ValueError):
            self.install(image=None, clickhouse_url="http://10.1.2.3:8123")
        with self.assertRaises(ValueError):
            self.install(image=None, clickhouse_url="http://localhost:8123")
        result = self.install(image=None, clickhouse_url="http://127.0.0.1:18123")
        self.assertFalse((self.root / "clickhouse").exists())
        self.assertFalse((self.quadlet / "erg-clickhouse.container").exists())
        self.assertFalse((self.systemd / "erg-clickhouse.service").exists())
        hub = (self.systemd / "erg-hub.service").read_text()
        self.assertIn("http://127.0.0.1:18123", hub)
        self.assertNotIn("systemctl --user enable --now erg-clickhouse.service", result["not_run"])
        state = json.loads((self.root / "install-state.json").read_text())
        self.assertEqual(state["clickhouse_url"], "http://127.0.0.1:18123")
        self.assertIsNone(state["image"])

    def test_upgrade_and_rollback_dry_runs_do_not_change_files(self):
        self.install()
        unit_path = self.quadlet / "erg-clickhouse.container"
        before = unit_path.read_text()
        state_before = (self.root / "install-state.json").read_text()
        upgraded = hub_install.upgrade(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            image=OTHER,
            venv=self.venv2,
            dry_run=True,
        )
        self.assertEqual(unit_path.read_text(), before)
        self.assertEqual((self.root / "install-state.json").read_text(), state_before)
        self.assertEqual(upgraded["executed"], [])
        plan = "\n".join(upgraded["not_run"])
        self.assertIn("systemctl --user stop erg-hub.service", plan)
        self.assertIn("erg hub backup", plan)
        self.assertIn(OTHER, plan)
        self.assertIn(str(self.venv2), plan)
        self.assertIn("systemctl --user start erg-clickhouse.service", plan)
        self.assertIn("systemctl --user start erg-hub.service", plan)
        self.assertIn("/healthz", plan)
        rolled = hub_install.rollback(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            dry_run=True,
        )
        self.assertEqual(rolled["executed"], [])
        self.assertIn(IMAGE, "\n".join(rolled["not_run"]))
        self.assertEqual(unit_path.read_text(), before)

    def test_applied_upgrade_then_rollback_restores_the_previous_unit(self):
        self.install()
        hub_install.upgrade(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            image=OTHER,
            venv=self.venv2,
            dry_run=False,
        )
        unit = (self.quadlet / "erg-clickhouse.container").read_text()
        hub = (self.systemd / "erg-hub.service").read_text()
        self.assertIn(OTHER, unit)
        self.assertNotIn(IMAGE, unit)
        self.assertIn(str(self.venv2), hub)
        self.assertEqual(
            hub_install.upgrade(
                root=self.root,
                systemd_dir=self.systemd,
                quadlet_dir=self.quadlet,
                image=OTHER,
                venv=self.venv2,
                dry_run=True,
            )["executed"],
            [],
        )
        hub_install.rollback(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            dry_run=False,
        )
        restored = (self.quadlet / "erg-clickhouse.container").read_text()
        hub = (self.systemd / "erg-hub.service").read_text()
        self.assertIn(IMAGE, restored)
        self.assertNotIn(OTHER, restored)
        self.assertIn(str(self.venv), hub)
        state = json.loads((self.root / "install-state.json").read_text())
        self.assertEqual(state["image"], IMAGE)
        self.assertIsNone(state["previous_image"])
        self.assertEqual((self.root / "clickhouse" / "data").is_dir(), True)

    def test_uninstall_dry_run_keeps_units_and_apply_keeps_data(self):
        self.install()
        data = self.root / "clickhouse" / "data"
        data.joinpath("marker").write_text("keep")
        dry = hub_install.uninstall(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            dry_run=True,
        )
        self.assertTrue((self.quadlet / "erg-clickhouse.container").exists())
        self.assertTrue((self.systemd / "erg-hub.service").exists())
        self.assertEqual(dry["executed"], [])
        self.assertIn(str(self.root), "\n".join(dry["not_run"]))
        applied = hub_install.uninstall(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            dry_run=False,
        )
        self.assertFalse((self.quadlet / "erg-clickhouse.container").exists())
        self.assertFalse((self.systemd / "erg-hub.service").exists())
        self.assertFalse((self.systemd / "erg-hub.slice").exists())
        self.assertEqual(data.joinpath("marker").read_text(), "keep")
        self.assertIn(str(self.root), applied["kept_data"])

    def test_cli_install_prints_the_unrun_host_commands(self):
        code = cli.main(
            [
                "hub",
                "install",
                "--root",
                str(self.root),
                "--systemd-dir",
                str(self.systemd),
                "--quadlet-dir",
                str(self.quadlet),
                "--image",
                IMAGE,
                "--venv",
                str(self.venv),
                "--uid",
                "1000",
                "--gid",
                "1000",
            ]
        )
        self.assertIn(code, (None, 0))
        self.assertTrue((self.quadlet / "erg-clickhouse.container").is_file())
        self.assertEqual(
            hub_service.install(
                root=self.root,
                systemd_dir=self.systemd,
                quadlet_dir=self.quadlet,
                image=IMAGE,
                venv=self.venv,
                uid=1000,
                gid=1000,
            )["runtime"],
            "podman",
        )

    def test_service_wrappers_match_the_installer(self):
        result = hub_service.install(
            root=self.root,
            systemd_dir=self.systemd,
            quadlet_dir=self.quadlet,
            image=IMAGE,
            venv=self.venv,
            uid=1000,
            gid=1000,
        )
        self.assertEqual(result["runtime"], "podman")
        self.assertEqual(os.listdir(self.quadlet), ["erg-clickhouse.container"])
