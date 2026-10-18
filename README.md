# nextbridge-workbench

Workbench control-plane driver for [NextBridge](https://github.com/siiway/NextBridge).

Maintains an outbound (NapCat-style reverse) WebSocket to a
[Workbench](https://github.com/siiway/Workbench) instance and exposes:

- **Control plane RPC** — `meta.info`, `drivers.list`, `rules.list`,
  `rules.reload`, `messages.recent`, `bindings.list`, `db.stats`
- **Bidirectional chat** — routed messages appear in the Workbench UI as
  `chat.inbound` events; messages typed there come back as `chat.send` RPCs
  and go through the normal bridge fan-out.

## Requirements

- NextBridge **>= 0.4** (this package is tested against 0.4.x)
- Python **>= 3.13**

All runtime dependencies (`httpx`, `websockets`, `pydantic`) are already part
of NextBridge core; installing this package into the NextBridge environment
adds nothing heavyweight.

> **Note** — `nextbridge_workbench.driver` imports NextBridge internals
> (`drivers.*`, `services.*`) at module level. That is by design: it is only
> ever imported *inside* a running NextBridge process (via the
> `nextbridge.drivers` entry point or `plugins.drivers.external`). The pairing
> CLI (`nextbridge_workbench.pair`) is standalone and works anywhere.

## Install

```bash
uv pip install nextbridge-workbench        # or: pip install nextbridge-workbench
```

For the Docker/Nix deployment where the image is read-only, the pip env in
`/app/.venv` is baked into the image and does not persist across container
restarts. Two options that do:

```bash
# Option A (no image change): install into the bind-mounted data dir and
# expose it via PYTHONPATH in the container environment.
docker run --rm -v ./data:/app/data \
  -e NEXTBRIDGE_DATA_PATH=/app/data \
  ghcr.io/siiway/nextbridge:latest \
  /app/.venv/bin/python -m pip install --target=/app/data/pylibs nextbridge-workbench
# then in docker-compose / nix container config:
#   volumes: ./data:/app/data
#   environment:
#     - NEXTBRIDGE_DATA_PATH=/app/data
#     - PYTHONPATH=/app/data/pylibs
```

```bash
# Option B: override the container command (works when the filesystem is
# writable at runtime). --no-deps avoids resolving the un-published
# `nextbridge` core package; runtime deps (httpx/websockets/pydantic) are
# already in the image.
command: ["/bin/sh", "-c", "/app/.venv/bin/pip install --no-deps nextbridge-workbench && python -m main"]
```

`--target` installs include `.dist-info`, so the `nextbridge.drivers`
entry-point is still discovered. Once the package is importable in the
running environment, no `plugins.*` config is required — only the
`workbench.<id>` block.

## Pair

1. In the Workbench UI click **“Pair NextBridge”** and copy the one-time code.
2. Exchange the code for a token and write the config block:

   ```bash
   # Standalone CLI — run anywhere NextBridge's data dir is reachable
   python -m nextbridge_workbench pair https://dash.siiway.org CODE \
       --name "prod" --id default --data-path /app/data

   # Or, inside the NextBridge checkout, as a registered subcommand:
   python main.py workbench pair https://dash.siiway.org CODE --name prod
   ```

   The standalone form works from the host against a bind-mounted `data/`
   directory and never needs the NextBridge source tree.

This writes a `workbench.<id>` block into the NextBridge config
(`config.json` / `.yaml` / `.toml`, taken from `$NEXTBRIDGE_DATA_PATH`).

## Configure

The entry point is auto-discovered once installed — you only need the
instance block:

```json
{
  "workbench": {
    "default": {
      "url": "https://dash.siiway.org",
      "token": "<from pair>",
      "workbench_instance_id": "<from pair>",
      "instance_name": "prod",
      "reconnect_min_seconds": 2,
      "reconnect_max_seconds": 60,
      "heartbeat_seconds": 30
    }
  }
}
```

If you prefer not to rely on entry-point auto-discovery, you can pin the
module explicitly:

```json
{
  "global": {
    "plugins": {
      "drivers": {
        "external": {
          "workbench": { "module": "nextbridge_workbench.driver" }
        }
      }
    }
  }
}
```

## Config keys

| Key | Default | Description |
|---|---|---|
| `url` | `""` | Workbench base URL (scheme auto-added as `https://` if missing) |
| `token` | `""` | Bearer token issued at pairing |
| `workbench_instance_id` | `""` | Stable id assigned by Workbench at pairing |
| `instance_name` | `""` | Human label shown in the Workbench UI |
| `reconnect_min_seconds` | `2` | Initial reconnect backoff |
| `reconnect_max_seconds` | `60` | Max reconnect backoff |
| `heartbeat_seconds` | `30` | Heartbeat interval |

## Wire protocol (NextBridge ⇄ Workbench)

Reverse-WS. NextBridge dials `{url}/api/nextbridge/relay` with:

```
Authorization: Bearer <token>
X-NextBridge-Instance: <workbench_instance_id>
X-NextBridge-Version: <core version>
```

Frames are JSON objects with a `kind` field:

- `hello` → `hello.ack` handshake (driver must ack same `instance_id`)
- `ping` / `pong` heartbeats
- `req` / `res` — Workbench-initiated RPC (see the RPC surface above)
- `event` — NextBridge-initiated pushes (`topic`: `chat.inbound`,
  `bridge.message`, `driver.status`)

Outbound events are buffered (max 512) while disconnected and flushed on
reconnect. `chat.send` is rate-limited (10 / 10s); `rules.reload` has a 5s
cooldown.

## Deployment in containers

The package registers a NextBridge driver entry point, so once it is
importable in the running environment `main.py` loads it automatically — no
config change beyond the `workbench.<id>` block. Because the Docker image
keeps its Python env at `/app/.venv` inside the (read-only) image layer,
prefer **Option A** from [Install](#install): install into the mounted data
dir with `pip install --target=/app/data/pylibs` and set
`PYTHONPATH=/app/data/pylibs`. `--target` installs ship `.dist-info`
metadata, so entry-point discovery works from there too.

## Versioning & compatibility

This driver touches NextBridge internals that are **not** a stable public API
(`services.db.msg_db`, `bridge.rules_snapshot` / `senders_snapshot` /
`register_sender`, `services.config_io`, `_DriverConfig`,
`DriverContext.version`). Compatibility is verified against NextBridge 0.4.x.
If a core bump moves an internal used here, RPC handlers fail individually
(logged, connection stays up) rather than crashing the driver — but pin your
NextBridge version if you need strict guarantees.

## Development

```bash
uv sync --group dev
uv build          # produces dist/*.whl and dist/*.tar.gz
```

The driver module can’t be unit-imported outside NextBridge (see the note
above), but the pairing CLI can be exercised standalone:

```bash
uv run python -m nextbridge_workbench --help
```

## Publishing (PyPI Trusted Publishing)

Releases are published from GitHub Actions using **trusted publishing**
(OIDC — no API token to store). See `.github/workflows/release.yml` and the
setup notes in that file. Tag a `vX.Y.Z` release matching `pyproject.toml` to
publish.

## License

GPL-3.0-or-later (matches NextBridge core).
