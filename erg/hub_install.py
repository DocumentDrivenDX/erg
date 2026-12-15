"""Write the hybrid hub's files and unit text. Never start a container or systemd.

``install`` creates the ClickHouse directories and unit files, then returns the host
commands it did not run (``systemctl``, ``loginctl``, and any image pull). Inside the
container, ``no-logs.xml`` listens on ``0.0.0.0`` so the published port can reach the
container interface. The unit publishes ``127.0.0.1:18123:8123`` and does not contain
``0.0.0.0``. ``clickhouse_url`` skips the container when an existing server is already
bound to a numeric loopback address.
"""

import getpass
import ipaddress
import json
import os
import re
import urllib.parse
from pathlib import Path

LOOPBACK_HTTP = "http://127.0.0.1:18123"
HOST_PUBLISH = "127.0.0.1:18123:8123"
CLICKHOUSE_MEMORY = "1350M"
HUB_MEMORY = "186M"
SLICE_MEMORY = "1536M"
CPU_QUOTA = "50%"
STATE_NAME = "install-state.json"
QUADLET_NAME = "erg-clickhouse.container"
DOCKER_UNIT = "erg-clickhouse.service"
HUB_UNIT = "erg-hub.service"
SLICE_UNIT = "erg-hub.slice"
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
_DIGEST = re.compile(r"@sha256:[0-9a-f]{64}\Z")
BACKUPS_XML = """<clickhouse>
  <storage_configuration>
    <disks>
      <backups>
        <type>local</type>
        <path>/backups/</path>
      </backups>
    </disks>
  </storage_configuration>
  <backups>
    <allowed_disk>backups</allowed_disk>
  </backups>
</clickhouse>
"""
USERS_XML = """<clickhouse>
  <users>
    <default>
      <password></password>
      <networks>
        <ip>::/0</ip>
      </networks>
      <access_management>1</access_management>
    </default>
  </users>
</clickhouse>
"""


def install(
    root=None,
    systemd_dir=None,
    quadlet_dir=None,
    image=None,
    venv=None,
    uid=None,
    gid=None,
    runtime="podman",
    clickhouse_url=None,
):
    """Write the hybrid layout. ``executed`` is always empty; ``not_run`` is the host plan."""
    root, systemd_dir, quadlet_dir = _layout_paths(root, systemd_dir, quadlet_dir)
    image, clickhouse_url, recorded_runtime = _install_choice(image, clickhouse_url, runtime)
    if venv is None:
        raise ValueError("pass venv for the erg environment the unit should start")
    uid = _require_id(os.getuid() if uid is None else uid, "uid")
    gid = _require_id(os.getgid() if gid is None else gid, "gid")
    state = _new_state(image, recorded_runtime, clickhouse_url, Path(venv), uid, gid)
    _write_layout(root, systemd_dir, quadlet_dir, state)
    return _result(_enable_commands(image is not None), recorded_runtime)


def upgrade(
    root=None,
    systemd_dir=None,
    quadlet_dir=None,
    image=None,
    venv=None,
    dry_run=True,
):
    """Plan a digest and venv switch. ``dry_run`` leaves every file untouched."""
    root, systemd_dir, quadlet_dir = _layout_paths(root, systemd_dir, quadlet_dir)
    state = _load_state(root)
    image, venv = _upgrade_target(state, image, venv)
    plan = _upgrade_commands(root, state, image, venv)
    if dry_run:
        return _result(plan, state.get("runtime"))
    updated = dict(state)
    updated["previous_image"] = state.get("image")
    updated["previous_venv"] = state.get("venv")
    updated["image"] = image
    updated["venv"] = venv
    _write_layout(root, systemd_dir, quadlet_dir, updated)
    return _result(plan, updated.get("runtime"))


def rollback(root=None, systemd_dir=None, quadlet_dir=None, dry_run=True):
    """Plan a return to the previous digest and venv. With no previous, name the current image."""
    root, systemd_dir, quadlet_dir = _layout_paths(root, systemd_dir, quadlet_dir)
    state = _load_state(root)
    image = state.get("previous_image") or state.get("image")
    venv = state.get("previous_venv") or state.get("venv")
    plan = _rollback_commands(image, venv)
    if dry_run:
        return _result(plan, state.get("runtime"))
    updated = dict(state)
    updated["image"] = image
    updated["venv"] = venv
    updated["previous_image"] = None
    updated["previous_venv"] = None
    _write_layout(root, systemd_dir, quadlet_dir, updated)
    return _result(plan, updated.get("runtime"))


def uninstall(root=None, systemd_dir=None, quadlet_dir=None, dry_run=True):
    """Plan unit removal. Apply deletes unit files and keeps the data directory."""
    root, systemd_dir, quadlet_dir = _layout_paths(root, systemd_dir, quadlet_dir)
    plan = _uninstall_commands(root)
    if dry_run:
        return _result(plan, None)
    for path in _unit_paths(systemd_dir, quadlet_dir):
        _remove_quiet(path)
    result = _result(plan, None)
    result["kept_data"] = str(root)
    return result


def _result(plan, runtime):
    result = {"executed": [], "not_run": plan}
    if runtime is not None:
        result["runtime"] = runtime
    return result


def _install_choice(image, clickhouse_url, runtime):
    _require_runtime(runtime)
    if image and clickhouse_url:
        raise ValueError("pass either a digest-pinned image or --clickhouse-url, not both")
    if clickhouse_url:
        return None, _require_loopback(clickhouse_url), "external"
    if not image:
        raise ValueError("pass a digest-pinned image or --clickhouse-url")
    _require_digest(image)
    return image, None, runtime


def _upgrade_target(state, image, venv):
    if image is not None and not state.get("image"):
        raise ValueError("this install uses --clickhouse-url and has no container image to switch")
    if image is None:
        image = state.get("image")
    if image is not None:
        _require_digest(image)
    if venv is None:
        venv = state.get("venv")
    if not venv:
        raise ValueError("install state has no venv")
    return image, str(venv)


def _new_state(image, runtime, clickhouse_url, venv, uid, gid):
    return {
        "clickhouse_url": clickhouse_url,
        "gid": gid,
        "image": image,
        "previous_image": None,
        "previous_venv": None,
        "runtime": runtime,
        "uid": uid,
        "venv": str(venv),
    }


def _layout_paths(root, systemd_dir, quadlet_dir):
    return (
        _one_path(root, (".local", "share", "erg-hub")),
        _one_path(systemd_dir, (".config", "systemd", "user")),
        _one_path(quadlet_dir, (".config", "containers", "systemd")),
    )


def _one_path(value, parts):
    if value is not None:
        return Path(value)
    return Path.home().joinpath(*parts)


def _require_runtime(runtime):
    if runtime not in ("podman", "docker"):
        raise ValueError("runtime must be podman or docker")


def _require_digest(image):
    if not isinstance(image, str) or _DIGEST.search(image) is None:
        raise ValueError(
            "ClickHouse image must be pinned as <name>@sha256:<64 lowercase hex digits>"
        )


def _require_loopback(url):
    if not isinstance(url, str):
        raise ValueError("ClickHouse URL must be plain loopback http://<ip>:<port>")
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme != "http"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
        or parsed.port is None
    ):
        raise ValueError("ClickHouse URL must be plain loopback http://<ip>:<port>")
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        raise ValueError("ClickHouse URL requires a numeric loopback address") from None
    if not address.is_loopback:
        raise ValueError("ClickHouse URL requires a numeric loopback address")
    return url


def _require_id(value, label):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("%s must be a non-negative integer" % label)
    return value


def _load_state(root):
    path = Path(root) / STATE_NAME
    try:
        text = path.read_text()
    except OSError:
        raise ValueError("no hybrid install state at %s" % root) from None
    try:
        state = json.loads(text)
    except json.JSONDecodeError:
        raise ValueError("hybrid install state is invalid") from None
    if not isinstance(state, dict):
        raise ValueError("hybrid install state is invalid")
    return state


def _write_layout(root, systemd_dir, quadlet_dir, state):
    _private_dir(root)
    if state.get("image"):
        _write_clickhouse(root, systemd_dir, quadlet_dir, state)
    else:
        for path in (quadlet_dir / QUADLET_NAME, systemd_dir / DOCKER_UNIT):
            _remove_quiet(path)
    _write_private(systemd_dir / HUB_UNIT, _hub_unit(state, root))
    _write_private(systemd_dir / SLICE_UNIT, _slice_unit())
    _write_private(root / STATE_NAME, json.dumps(state, indent=2, sort_keys=True) + "\n")


def _write_clickhouse(root, systemd_dir, quadlet_dir, state):
    base = root / "clickhouse"
    _private_dir(base)
    for name in ("data", "logs", "backups", "config.d", "users.d"):
        _private_dir(base / name)
    _write_private(base / "config.d" / "no-logs.xml", _no_logs_xml())
    _write_private(base / "config.d" / "backups.xml", BACKUPS_XML)
    _write_private(base / "users.d" / "loopback.xml", USERS_XML)
    if state.get("runtime") == "docker":
        _write_private(systemd_dir / DOCKER_UNIT, _docker_unit(state, root))
        _remove_quiet(quadlet_dir / QUADLET_NAME)
    else:
        _write_private(quadlet_dir / QUADLET_NAME, _quadlet(state, root))
        _remove_quiet(systemd_dir / DOCKER_UNIT)


def _private_dir(path):
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def _write_private(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(".%s.tmp" % path.name)
    payload = text.encode("utf-8")
    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        offset = 0
        while offset < len(payload):
            offset += os.write(fd, payload[offset:])
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(temporary, 0o600)
    os.replace(str(temporary), str(path))
    os.chmod(path, 0o600)


def _remove_quiet(path):
    try:
        path.unlink()
    except FileNotFoundError:
        return


def _unit_paths(systemd_dir, quadlet_dir):
    return (
        quadlet_dir / QUADLET_NAME,
        systemd_dir / DOCKER_UNIT,
        systemd_dir / HUB_UNIT,
        systemd_dir / SLICE_UNIT,
    )


def _no_logs_xml():
    lines = [
        "<clickhouse>",
        "  <listen_host>0.0.0.0</listen_host>",
        "  <logger>",
        "    <level>warning</level>",
        "    <console>1</console>",
        "  </logger>",
        "  <max_server_memory_usage>1150000000</max_server_memory_usage>",
        "  <mark_cache_size>67108864</mark_cache_size>",
        "  <uncompressed_cache_size>0</uncompressed_cache_size>",
    ]
    for table in LOG_TABLES:
        lines.append('  <%s remove="1"/>' % table)
    lines.extend(["</clickhouse>", ""])
    return "\n".join(lines)


def _mounts(root):
    base = root / "clickhouse"
    return (
        (base / "data", "/var/lib/clickhouse", False),
        (base / "logs", "/var/log/clickhouse-server", False),
        (base / "backups", "/backups", False),
        (base / "config.d", "/etc/clickhouse-server/config.d", True),
        (base / "users.d", "/etc/clickhouse-server/users.d", True),
    )


def _quadlet(state, root):
    lines = [
        "[Unit]",
        "Description=Erg hub ClickHouse",
        "After=network-online.target",
        "",
        "[Container]",
        "Image=%s" % state["image"],
        "ContainerName=erg-clickhouse",
        "User=%d:%d" % (int(state["uid"]), int(state["gid"])),
        "PublishPort=%s" % HOST_PUBLISH,
        "Environment=CLICKHOUSE_SKIP_USER_SETUP=1",
    ]
    for source, target, read_only in _mounts(root):
        suffix = ":ro" if read_only else ""
        lines.append("Volume=%s:%s%s" % (source, target, suffix))
    lines.extend(
        [
            "PodmanArgs=--memory=1350m --cpus=0.5",
            "",
            "[Service]",
            "MemoryMax=%s" % CLICKHOUSE_MEMORY,
            "CPUQuota=%s" % CPU_QUOTA,
            "Slice=%s" % SLICE_UNIT,
            "Restart=on-failure",
            "",
            "[Install]",
            "WantedBy=default.target",
            "",
        ]
    )
    return "\n".join(lines)


def _docker_unit(state, root):
    flags = [
        "/usr/bin/docker run --rm --name erg-clickhouse",
        "--user %d:%d" % (int(state["uid"]), int(state["gid"])),
        "-p %s" % HOST_PUBLISH,
        "--memory=1350m --cpus=0.5",
        "-e CLICKHOUSE_SKIP_USER_SETUP=1",
    ]
    for source, target, read_only in _mounts(root):
        suffix = ":ro" if read_only else ""
        flags.append("-v %s:%s%s" % (source, target, suffix))
    flags.append(state["image"])
    lines = [
        "[Unit]",
        "Description=Erg hub ClickHouse",
        "After=network-online.target",
        "",
        "[Service]",
        "ExecStart=%s" % " ".join(flags),
        "MemoryMax=%s" % CLICKHOUSE_MEMORY,
        "CPUQuota=%s" % CPU_QUOTA,
        "Slice=%s" % SLICE_UNIT,
        "Restart=on-failure",
        "",
        "[Install]",
        "WantedBy=default.target",
        "",
    ]
    return "\n".join(lines)


def _hub_unit(state, root):
    url = state.get("clickhouse_url") or LOOPBACK_HTTP
    after = "After=network-online.target"
    if state.get("image"):
        after += " erg-clickhouse.service"
    command = "%s/bin/erg hub serve --database %s --clickhouse-url %s" % (
        state["venv"],
        root / "meta.db",
        url,
    )
    return "\n".join(
        [
            "[Unit]",
            "Description=Erg hub",
            after,
            "",
            "[Service]",
            "ExecStart=%s" % command,
            "MemoryMax=%s" % HUB_MEMORY,
            "CPUQuota=%s" % CPU_QUOTA,
            "Slice=%s" % SLICE_UNIT,
            "Nice=10",
            "Restart=on-failure",
            "",
            "[Install]",
            "WantedBy=default.target",
            "",
        ]
    )


def _slice_unit():
    return "\n".join(
        [
            "[Unit]",
            "Description=Erg hub combined 1.5 GB cap",
            "",
            "[Slice]",
            "MemoryMax=%s" % SLICE_MEMORY,
            "CPUQuota=%s" % CPU_QUOTA,
            "",
        ]
    )


def _enable_commands(start_clickhouse):
    commands = [
        "loginctl enable-linger %s" % getpass.getuser(),
        "systemctl --user daemon-reload",
    ]
    if start_clickhouse:
        commands.append("systemctl --user enable --now erg-clickhouse.service")
    commands.append("systemctl --user enable --now erg-hub.service")
    return commands


def _service_url(state):
    return state.get("clickhouse_url") or LOOPBACK_HTTP


def _upgrade_commands(root, state, image, venv):
    backup = "erg hub backup --database %s --backup-dir %s --clickhouse-url %s" % (
        root / "meta.db",
        root / "clickhouse" / "backups",
        _service_url(state),
    )
    commands = [
        "systemctl --user stop erg-hub.service",
        backup,
    ]
    if image:
        commands.append("switch ClickHouse image to %s (not pulled, not started)" % image)
    commands.append("switch erg-hub ExecStart to %s (unit file only)" % venv)
    commands.append("systemctl --user daemon-reload")
    if image or state.get("image"):
        commands.append("systemctl --user start erg-clickhouse.service")
    commands.append("systemctl --user start erg-hub.service")
    commands.append("check /healthz for clickhouse.reachable and a readable meta.db")
    return commands


def _rollback_commands(image, venv):
    commands = [
        "systemctl --user stop erg-hub.service",
        "systemctl --user stop erg-clickhouse.service",
    ]
    if image:
        commands.append("restore ClickHouse image %s (not pulled, not started)" % image)
    if venv:
        commands.append("restore erg-hub ExecStart to %s (unit file only)" % venv)
    commands.extend(
        [
            "restore the pre-upgrade backup with erg hub restore (not run)",
            "systemctl --user daemon-reload",
            "systemctl --user start erg-clickhouse.service",
            "systemctl --user start erg-hub.service",
            "check /healthz for clickhouse.reachable and a readable meta.db",
        ]
    )
    return commands


def _uninstall_commands(root):
    return [
        "systemctl --user stop erg-hub.service",
        "systemctl --user disable --now erg-hub.service",
        "systemctl --user disable --now erg-clickhouse.service",
        "systemctl --user daemon-reload",
        "remove erg-clickhouse.container, erg-clickhouse.service, erg-hub.service, and erg-hub.slice",
        "data directory kept: %s" % root,
    ]
