# Hawser

Remote Docker agent for [Dockhand](https://dockhand.pro), written in Rust.

Hawser connects a Docker host to Dockhand or exposes the Docker API directly.
It is a Rust rewrite of the Go agent [Finsys/hawser](https://github.com/Finsys/hawser), with the same binary name (`hawser`), config file (`/etc/hawser/config`), systemd unit and container contract.

## Modes

- **Edge mode.** Set `DOCKHAND_SERVER_URL` and `TOKEN`. The agent connects outbound to Dockhand over WebSocket (`ws://` or `wss://`) and handles Docker API requests, logs and events, exec/attach sessions, compose operations and host metrics. It reconnects automatically with backoff. A health endpoint stays on `BIND_ADDRESS:PORT` at `/_hawser/health`.
- **Standard mode.** Leave `DOCKHAND_SERVER_URL` unset. The agent listens on `BIND_ADDRESS:PORT` (default `0.0.0.0:2376`) and proxies the Docker API. When `TOKEN` is set, clients must send it in the `X-Hawser-Token` header. Extra endpoints: `/_hawser/health` (no auth), `/_hawser/info` and `/_hawser/compose`.

`hawser standard` is accepted for compatibility. Which mode runs depends on `DOCKHAND_SERVER_URL`.

## Install

Run the [install script](scripts/install.sh):

```bash
curl -fsSL https://raw.githubusercontent.com/ForkPrince/hawser-rust/main/scripts/install.sh | bash
```

It downloads the binary for your OS/architecture, writes `/etc/hawser/config` and installs a systemd or OpenRC service. Set `HAWSER_VERSION=vX.Y.Z` to install a tagged release instead of the latest build.

## Run

```bash
# Standard mode
PORT=2376 TOKEN=secret ./hawser standard

# Edge mode
DOCKHAND_SERVER_URL=wss://dockhand.example.com/api/hawser/connect \
TOKEN=your-token ./hawser

./hawser --help
./hawser --version
```

The systemd unit is in `scripts/`. The `Dockerfile` packages the binary with the docker CLI, compose, git and wget. An Ansible role is in `ansible/`.

## Configuration

Configure Hawser with environment variables.

| Variable | Default | Meaning |
|---|---|---|
| `DOCKHAND_SERVER_URL` | none | Edge mode WebSocket URL (`ws://` or `wss://`) |
| `TOKEN` | none | Auth token. Edge mode needs it with the URL. Standard mode needs it for non-loopback binds. |
| `TOKEN_FILE` | none | File containing the token. Takes precedence over `TOKEN`. |
| `CA_CERT` | none | CA certificate for a self-signed Dockhand (edge mode, `wss://`) |
| `TLS_SKIP_VERIFY` | `false` | Skip TLS verification (edge mode, insecure) |
| `PORT` | `2376` | Standard mode and health listen port |
| `BIND_ADDRESS` | `0.0.0.0` | Listen address |
| `TLS_CERT` / `TLS_KEY` | none | Standard mode HTTPS certificate and key. Set both or neither. |
| `ALLOW_INSECURE_NO_AUTH` | `false` | Allow a non-loopback standard bind with no token (insecure) |
| `DOCKER_SOCKET` | auto-detected | Docker or podman socket path, including rootless podman |
| `DOCKER_HOST` | none | `unix:///path` or `tcp://host:port` Docker endpoint |
| `STACKS_DIR` | `/data/stacks` | Directory for compose stack files |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

Timeout, reconnect and agent identity settings (`AGENT_ID`, `AGENT_NAME`, `HEARTBEAT_INTERVAL`, `REQUEST_TIMEOUT`, `COMPOSE_TIMEOUT`, `RECONNECT_DELAY`, `MAX_RECONNECT_DELAY`, `WELCOME_TIMEOUT`, `MAX_MESSAGE_SIZE_MB`, `COMPOSE_SYSTEMD_UNITS`, `SKIP_DF_COLLECTION`) have defaults you rarely need to change.

Socket auto-detection checks, in order: `/var/run/docker.sock`, `~/.docker/run/docker.sock`, `~/.orbstack/run/docker.sock`, `/run/docker.sock`, `/run/podman/podman.sock` and `$XDG_RUNTIME_DIR/podman/podman.sock`.

## Build

```bash
cargo build --release   # binary at target/release/hawser
```

Requires a stable Rust toolchain.

## License

MIT, see [LICENSE](LICENSE). Original Go implementation © Finsys / Jarek Krochmalski; this Rust rewrite keeps the same license and attribution.
