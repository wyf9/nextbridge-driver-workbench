"""Minimal config-file I/O used by the pairing CLI outside NextBridge.

This is a self-contained copy of the subset of ``services/config_io.py`` from
NextBridge (GPL-3.0-or-later) that the pairing flow needs, so that
``python -m nextbridge_workbench pair`` works even when the NextBridge source
tree is not importable (e.g. running the CLI from the host against a bind
mounted ``data/`` directory).

Behaviour matches upstream: format inferred from the file extension, atomic
writes (temp file + fsync + os.replace), optional ``.bak`` backup.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import tomllib
from pathlib import Path
from typing import Any

_YAML_EXTS = {".yaml", ".yml"}
_TOML_EXTS = {".toml"}

_CONFIG_NAMES = ["config.json", "config.yaml", "config.yml", "config.toml"]


def find_config(directory: Path) -> Path | None:
    """Return the first existing config file found in *directory*."""
    for name in _CONFIG_NAMES:
        p = directory / name
        if p.is_file():
            return p
    return None


def load_config(path: Path) -> dict[str, Any]:
    """Load a config file; format is inferred from the file extension."""
    ext = path.suffix.lower()
    if ext in _YAML_EXTS:
        import yaml  # pyyaml

        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    if ext in _TOML_EXTS:
        with open(path, "rb") as f:
            return tomllib.load(f)
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _serialize(data: dict[str, Any], ext: str) -> bytes:
    if ext in _YAML_EXTS:
        import yaml  # pyyaml

        return yaml.dump(
            data, allow_unicode=True, sort_keys=False, default_flow_style=False
        ).encode("utf-8")
    if ext in _TOML_EXTS:
        import tomli_w

        return tomli_w.dumps(data).encode("utf-8")
    return json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")


def _atomic_write(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(
        dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    try:
        dfd = os.open(str(path.parent), os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


def backup_file(path: Path) -> Path | None:
    """Copy *path* to ``<name>.bak`` before a write; returns the backup path."""
    if not path.is_file():
        return None
    bak = path.with_name(path.name + ".bak")
    shutil.copy2(path, bak)
    return bak


def save_config(data: dict[str, Any], path: Path, *, backup: bool = False) -> None:
    """Atomically save *data* to *path*; format inferred from the extension.

    Default matches upstream ``services/config_io.save_config`` (no backup);
    callers that modify a user-maintained config pass ``backup=True``.
    """
    if backup:
        backup_file(path)
    _atomic_write(path, _serialize(data, path.suffix.lower()))
