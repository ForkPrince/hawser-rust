#!/bin/bash
set -e

# Hawser Installation Script
# Usage: curl -fsSL https://raw.githubusercontent.com/ForkPrince/hawser-rust/main/scripts/install.sh | bash

VERSION="${HAWSER_VERSION:-latest}"
REPO="${HAWSER_REPO:-ForkPrince/hawser-rust}"
INSTALL_DIR="${INSTALL_DIR:-/usr/local/bin}"
CONFIG_DIR="/etc/hawser"

# Detect OS and architecture
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m)

case "$ARCH" in
    x86_64)
        ARCH="amd64"
        ;;
    aarch64|arm64)
        ARCH="arm64"
        ;;
    armv7l|armv7|arm)
        ARCH="arm"
        ;;
    riscv64|riscv64le)
        ARCH="riscv64"
        ;;
    *)
        echo "Unsupported architecture: $ARCH"
        exit 1
        ;;
esac

# Detect container runtime (Docker or Podman)
if [ -n "${HAWSER_CONTAINER_RUNTIME:-}" ]; then
    CONTAINER_RUNTIME="$HAWSER_CONTAINER_RUNTIME"
elif [ -S /var/run/docker.sock ] && { readlink -f /var/run/docker.sock 2>/dev/null || readlink /var/run/docker.sock 2>/dev/null; } | grep -q podman; then
    # /var/run/docker.sock is a symlink to the podman socket
    CONTAINER_RUNTIME="podman"
elif [ -S /run/podman/podman.sock ]; then
    CONTAINER_RUNTIME="podman"
elif [ -S /var/run/docker.sock ]; then
    CONTAINER_RUNTIME="docker"
elif command -v podman &> /dev/null; then
    CONTAINER_RUNTIME="podman"
else
    CONTAINER_RUNTIME="docker"
fi

if [ "$CONTAINER_RUNTIME" = "podman" ]; then
    if [ -S /run/podman/podman.sock ]; then
        DOCKER_SOCKET="/run/podman/podman.sock"
    elif [ -n "${XDG_RUNTIME_DIR:-}" ] && [ -S "$XDG_RUNTIME_DIR/podman/podman.sock" ]; then
        DOCKER_SOCKET="$XDG_RUNTIME_DIR/podman/podman.sock"
    else
        DOCKER_SOCKET="/run/podman/podman.sock"
    fi
    RUNTIME_UNIT="podman.socket"
else
    CONTAINER_RUNTIME="docker"
    DOCKER_SOCKET="/var/run/docker.sock"
    RUNTIME_UNIT="docker.service"
fi

echo "Installing Hawser for ${OS}/${ARCH} (runtime: ${CONTAINER_RUNTIME})..."

# Determine download URL
# "latest" installs the rolling development build published by
# .github/workflows/build.yml on the "latest" tag: one raw binary per
# architecture, named hawser-linux-<arch>. Set HAWSER_VERSION=vX.Y.Z to
# install a tagged release tarball instead.
if [ "$VERSION" = "latest" ]; then
    RAW_BINARY=1
    DOWNLOAD_URL="https://github.com/${REPO}/releases/download/latest/hawser-linux-${ARCH}"
else
    # Remove 'v' prefix if present
    VERSION_NUM="${VERSION#v}"
    RAW_BINARY=0
    DOWNLOAD_URL="https://github.com/${REPO}/releases/download/v${VERSION_NUM}/hawser_${VERSION_NUM}_${OS}_${ARCH}.tar.gz"
fi

# Create temporary directory
TMP_DIR=$(mktemp -d)
trap "rm -rf $TMP_DIR" EXIT

# Download (and extract, for tarball releases)
echo "Downloading from $DOWNLOAD_URL..."
if [ "$RAW_BINARY" = "1" ]; then
    curl -fsSL "$DOWNLOAD_URL" -o "$TMP_DIR/hawser"
else
    curl -fsSL "$DOWNLOAD_URL" -o "$TMP_DIR/hawser.tar.gz"
    tar -xzf "$TMP_DIR/hawser.tar.gz" -C "$TMP_DIR"
fi

# Install binary
echo "Installing binary to $INSTALL_DIR..."
sudo install -m 755 "$TMP_DIR/hawser" "$INSTALL_DIR/hawser"

# Create config directory
echo "Creating config directory..."
sudo mkdir -p "$CONFIG_DIR"

# Create stacks directory
echo "Creating stacks directory..."
sudo mkdir -p /data/stacks

# Create default config file if it doesn't exist
if [ ! -f "$CONFIG_DIR/config" ]; then
    echo "Creating default config file..."
    sudo tee "$CONFIG_DIR/config" > /dev/null << EOF
# Hawser Configuration
# See https://github.com/ForkPrince/hawser-rust for documentation

# Container socket path (${CONTAINER_RUNTIME})
DOCKER_SOCKET=${DOCKER_SOCKET}

#################### Standard Mode (comment out for Edge mode) ####################
PORT=2376

# REQUIRED: Standard mode listens on all interfaces and proxies to the Docker
# socket, so a token is required to start. Set the same token in Dockhand when
# adding this environment. (For a local-only agent instead, leave TOKEN unset
# and add BIND_ADDRESS=127.0.0.1.)
TOKEN=change-me-before-starting

# TLS configuration (optional, Standard mode only)
# TLS_CERT=/etc/hawser/server.crt
# TLS_KEY=/etc/hawser/server.key

################# Edge Mode (uncomment and configure for Edge mode) ###############
# DOCKHAND_SERVER_URL=wss://your-dockhand.example.com/api/hawser/connect
# TOKEN=your-agent-token-taken-from-dockhand

# TLS configuration for self-signed Dockhand (optional, Edge mode only)
# CA_CERT=/etc/hawser/dockhand-ca.crt
# TLS_SKIP_VERIFY=false

# Agent identification (optional)
# AGENT_NAME=my-server

# Edge mode only needs port 2376 open for Docker's HEALTHCHECK directive.
# Restrict it to localhost so the host has no externally-reachable surface:
# BIND_ADDRESS=127.0.0.1
EOF
fi

# The config can hold a TOKEN, so it must not be world-readable.
sudo chmod 600 "$CONFIG_DIR/config"

# Install systemd service if systemd is available
if command -v systemctl &> /dev/null; then
    echo "Installing systemd service (${CONTAINER_RUNTIME})..."
    sudo tee /etc/systemd/system/hawser.service > /dev/null << EOF
[Unit]
Description=Hawser - Remote Docker Agent for Dockhand
Documentation=https://github.com/ForkPrince/hawser-rust
After=network-online.target ${RUNTIME_UNIT}
Wants=network-online.target ${RUNTIME_UNIT}
Requires=${RUNTIME_UNIT}

[Service]
Type=simple
ExecStart=/usr/local/bin/hawser
Restart=always
RestartSec=10
EnvironmentFile=/etc/hawser/config

# Security hardening
NoNewPrivileges=false
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=${DOCKER_SOCKET} /data/stacks

[Install]
WantedBy=multi-user.target
EOF

    if [ "$CONTAINER_RUNTIME" = "podman" ]; then
        # Root Podman socket is created by the socket unit
        sudo systemctl enable --now podman.socket > /dev/null 2>&1 || true
    fi

    echo "Reloading systemd..."
    sudo systemctl daemon-reload
    INIT_SYSTEM="systemd"
elif command -v rc-service &> /dev/null; then
    # OpenRC (Alpine Linux)
    echo "Installing OpenRC service (${CONTAINER_RUNTIME})..."

    # Create wrapper script that sources config and runs hawser
    sudo tee /usr/local/bin/hawser-wrapper > /dev/null << 'EOF'
#!/bin/sh
# Wrapper script for hawser that loads config file
if [ -f /etc/hawser/config ]; then
    set -a  # Automatically export all variables
    . /etc/hawser/config
    set +a
fi
exec /usr/local/bin/hawser "$@"
EOF
    sudo chmod +x /usr/local/bin/hawser-wrapper

    # Create init script that uses the wrapper
    if [ "$CONTAINER_RUNTIME" = "podman" ]; then
        OPENRC_DEPEND="need net
    after podman"
    else
        OPENRC_DEPEND="need net docker
    after docker"
    fi
    sudo tee /etc/init.d/hawser > /dev/null << EOF
#!/sbin/openrc-run

name="hawser"
description="Hawser - Remote Docker Agent for Dockhand"
command="/usr/local/bin/hawser-wrapper"
command_background="yes"
pidfile="/run/\${RC_SVCNAME}.pid"
start_stop_daemon_args="--stdout /var/log/hawser.log --stderr /var/log/hawser.log"

depend() {
    ${OPENRC_DEPEND}
}
EOF
    sudo chmod +x /etc/init.d/hawser
    INIT_SYSTEM="openrc"
fi

echo ""
echo "Hawser installed successfully!"
echo ""
echo "Configuration: $CONFIG_DIR/config"
echo ""

if [ "$INIT_SYSTEM" = "systemd" ]; then
    echo "Service management:"
    echo "  sudo systemctl start hawser    # Start the service"
    echo "  sudo systemctl stop hawser     # Stop the service"
    echo "  sudo systemctl status hawser   # Check service status"
    echo "  sudo systemctl enable hawser   # Enable on boot"
    echo "  sudo journalctl -u hawser -f   # View logs"
    echo ""
elif [ "$INIT_SYSTEM" = "openrc" ]; then
    echo "Service management:"
    echo "  sudo rc-service hawser start   # Start the service"
    echo "  sudo rc-service hawser stop    # Stop the service"
    echo "  sudo rc-service hawser status  # Check service status"
    echo "  sudo rc-update add hawser      # Enable on boot"
    echo "  tail -f /var/log/hawser.log    # View logs"
    echo ""
fi

echo "Manual run (for testing):"
echo "  Standard mode: PORT=2376 TOKEN=secret hawser standard"
echo "  Edge mode:     DOCKHAND_SERVER_URL=wss://... TOKEN=your-token hawser"
