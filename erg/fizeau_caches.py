"""Local readers for the fizeau quota caches erg projects into its ledger.

fizeau writes one small JSON snapshot per tool under ``~/.local/state/fizeau``
(``claude-quota.json``, ``codex-quota.json``, ``gemini-quota.json`` and
``grok-quota.json``). Each file is read through the same path-safe,
size-limited machinery as the Grok and Antigravity session readers, then handed
to :mod:`erg.fizeau_quota`, which stays pure. A missing cache stays unknown: it
never becomes a row, and a snapshot without a usable ``captured_at`` is degraded
instead of dated "now", because fabricating an observation time would pretend a
stale reading is current. Rows key their uid on the capture time, so
re-collecting an unchanged cache upserts instead of duplicating history. A
window whose retained values SQLite cannot bind intact (an unpaired UTF-16
surrogate in text, or an integer outside the signed 64-bit domain) is rejected
before emission and counted as a source error; every other row and source still
collects.
"""

import os
from pathlib import Path

from . import collect, fizeau_quota, session_sources

# Quota snapshots are small JSON documents; anything larger is not one.
QUOTA_LIMIT = 256 * 1024


def quota_root():
    return Path(
        os.environ.get("FIZEAU_STATE_DIR") or Path(collect.HOME, ".local", "state", "fizeau")
    ).expanduser()


def read_cache(path, root):
    """Parse one tool's cache file; unusable records raise like other readers."""
    cache = session_sources.read_object(path, root, QUOTA_LIMIT)
    stamp = session_sources.session_time(cache.get("captured_at"))
    if stamp is None:
        raise ValueError("quota cache has no usable capture time")
    return cache, stamp


def collect_fizeau_quota():
    """Emit quota rows for locally cached fizeau snapshots; return skip count."""
    scan = session_sources.Scan()
    rows = []
    rejects = []
    with scan.source():
        root = session_sources.real_root(quota_root())
        for tool in fizeau_quota.TOOLS:
            with scan.source():
                cache, stamp = read_cache(root / (tool + "-quota.json"), root)
                scan.files += 1
                rows.extend(fizeau_quota.events({tool: cache}, stamp, rejects))
    # Rejected windows degrade their source instead of crashing the store;
    # they never silence the rows and sources around them.
    scan.errors += len(rejects)
    for row in rows:
        collect.emit(row)
    scan.status("fizeau_quota", "Quota windows cached locally by fizeau.")
    return scan.skipped
