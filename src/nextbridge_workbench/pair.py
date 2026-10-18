"""Pairing CLI — exchange a one-time Workbench code for a long-lived token.

Deliberately has **no NextBridge imports** so it can run standalone:

    python -m nextbridge_workbench pair <url> <code> [--name LABEL] [--id KEY]
    nextbridge-workbench pair <url> <code>

It writes a ``workbench.<key>`` block into the NextBridge config file found
under the data directory (``NEXTBRIDGE_DATA_PATH`` / ``--data-path``).

Pairing flow:
  1. User clicks "Pair NextBridge" in Workbench, gets a one-time code.
  2. Run this command; the code is exchanged for a long-lived token.
  3. Restart NextBridge; the driver loads and dials Workbench.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

import httpx

from nextbridge_workbench import _configio as config_io


def _http_base(url: str) -> str:
    raw = url.strip()
    if not raw:
        raise SystemExit(f"Invalid workbench URL: {url}")
    if "://" not in raw:
        raw = "https://" + raw

    parsed = urlparse(raw)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        netloc_or_path = parsed.netloc or parsed.path
        parsed = urlparse("https://" + netloc_or_path)
        scheme = "https"

    netloc = parsed.netloc
    if not netloc:
        raise SystemExit(f"Invalid workbench URL: {url}")
    path = parsed.path.rstrip("/")
    return f"{scheme}://{netloc}{path}"


def cmd_pair(
    workbench_url: str,
    code: str,
    instance_name: str | None,
    inst_id: str = "default",
    data_path: str | None = None,
) -> None:
    base = _http_base(workbench_url)
    endpoint = f"{base}/api/nextbridge/pair"

    payload: dict[str, object] = {"code": code.strip()}
    if instance_name:
        payload["instance_name"] = instance_name.strip()

    print(f"Pairing with Workbench at {endpoint}...")
    try:
        resp = httpx.post(endpoint, json=payload, timeout=20.0)
    except httpx.HTTPError as exc:
        print(f"Failed to reach Workbench: {exc}", file=sys.stderr)
        sys.exit(2)

    if resp.status_code >= 400:
        print(f"Pairing failed ({resp.status_code}): {resp.text}", file=sys.stderr)
        sys.exit(3)

    try:
        body = resp.json()
    except ValueError:
        print(f"Workbench returned non-JSON: {resp.text[:200]}", file=sys.stderr)
        sys.exit(3)

    token = body.get("token")
    wb_instance_id = body.get("instance_id")
    if not token or not wb_instance_id:
        print(
            f"Workbench response missing token/instance_id: {body}", file=sys.stderr
        )
        sys.exit(3)

    data_dir = Path(
        data_path
        or os.environ.get("NEXTBRIDGE_DATA_PATH")
        or os.environ.get("nextbridge_data_path")
        or "data"
    )
    config_path = config_io.find_config(data_dir)
    if config_path is None:
        config_path = data_dir / "config.json"
        config: dict = {}
    else:
        config = config_io.load_config(config_path)

    wb_section = config.setdefault("workbench", {})
    if not isinstance(wb_section, dict):
        print(
            "Existing `workbench` block in config is not a mapping; "
            "refusing to overwrite",
            file=sys.stderr,
        )
        sys.exit(4)

    inst_block = wb_section.setdefault(inst_id, {})
    inst_block.update(
        {
            "url": base,
            "token": token,
            "workbench_instance_id": wb_instance_id,
            "instance_name": instance_name or inst_block.get("instance_name", ""),
        }
    )

    # The pairing CLI edits a user-maintained config file — keep a .bak.
    config_io.save_config(config, config_path, backup=True)
    print(
        f"\nPaired with Workbench.\n"
        f"  url:                   {base}\n"
        f"  workbench instance_id: {wb_instance_id}\n"
        f"  local config key:      workbench.{inst_id}\n"
        f"  config file:           {config_path}\n\n"
        f"Restart NextBridge to bring the link up."
    )


def build_parser(prog: str = "nextbridge-workbench") -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=prog, description="NextBridge Workbench driver utilities"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    pair_parser = sub.add_parser("pair", help="Pair with a Workbench instance")
    pair_parser.add_argument("url", help="Workbench base URL")
    pair_parser.add_argument("code", help="One-time pairing code")
    pair_parser.add_argument(
        "--name", dest="instance_name", default=None, help="Instance label"
    )
    pair_parser.add_argument(
        "--id", dest="inst_id", default="default", help="Local config key"
    )
    pair_parser.add_argument(
        "--data-path",
        "-d",
        dest="data_path",
        default=None,
        help="NextBridge data directory (default: $NEXTBRIDGE_DATA_PATH or ./data)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "pair":
        cmd_pair(
            args.url,
            args.code,
            args.instance_name,
            args.inst_id,
            args.data_path,
        )


if __name__ == "__main__":
    main()
