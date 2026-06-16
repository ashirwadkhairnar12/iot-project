#!/usr/bin/env bash
# =============================================================
# EC2 bootstrap script — Ubuntu 22.04 / 24.04
#
# What this does:
#   1. Installs Docker CE
#   2. Writes .env
#   3. Starts TimescaleDB + Dashboard via docker-compose
#      (init.sql is auto-applied by the TimescaleDB container)
#
# Run as root:  sudo bash ec2-setup.sh
# =============================================================
set -euo pipefail

log() { echo -e "\n\033[1;36m=== $* ===\033[0m"; }
die() { echo -e "\033[1;31mERROR: $*\033[0m" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "Please run as root (sudo bash ec2-setup.sh)"

if [[ -z "${DB_PASSWORD:-}" ]]; then
  read -rsp "Enter a strong password for the iot_user DB account: " DB_PASSWORD
  echo
  [[ -n "$DB_PASSWORD" ]] || die "Password cannot be empty"
fi

PROJECT_DIR=/opt/iot-pipeline


### ── 1. System packages ──────────────────────────────────────
log "1/3  System update & base packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y curl gnupg lsb-release ca-certificates \
                   apt-transport-https software-properties-common


### ── 2. Docker CE ────────────────────────────────────────────
log "2/3  Installing Docker"
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  | gpg --dearmor -o /usr/share/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/usr/share/keyrings/docker.gpg] \
https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" \
  > /etc/apt/sources.list.d/docker.list
apt-get update -y
apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin

systemctl enable docker
systemctl start  docker
usermod -aG docker "${SUDO_USER:-ubuntu}" 2>/dev/null || true


### ── 3. Write .env + start containers ───────────────────────
log "3/3  Writing .env and starting containers"
cat > "${PROJECT_DIR}/.env" <<ENV
DB_HOST=timescaledb
DB_PORT=5432
DB_NAME=iot_data
DB_USER=iot_user
DB_PASSWORD=${DB_PASSWORD}
ENV
chmod 600 "${PROJECT_DIR}/.env"

cd "${PROJECT_DIR}"
docker compose up -d --build

PUBLIC_IP=$(curl -sf http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || echo "<EC2-public-ip>")

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║  ✅  Setup complete!                                 ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Dashboard   →  http://${PUBLIC_IP}"
echo "║  TimescaleDB →  ${PUBLIC_IP}:5432 (Docker container) ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Security checklist:                                 ║"
echo "║  • EC2 SG: open port 80 for dashboard (0.0.0.0/0)   ║"
echo "║  • EC2 SG: port 5432 — Lambda SG only, NOT public   ║"
echo "║  • Change DB_PASSWORD in .env before production      ║"
echo "╚══════════════════════════════════════════════════════╝"
