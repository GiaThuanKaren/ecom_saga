#!/usr/bin/env bash
# Kiểm tra môi trường trước khi scaffold.
set -euo pipefail

ok()   { printf '  \033[32m✓\033[0m %s\n' "$1"; }
fail() { printf '  \033[31m✗\033[0m %s\n' "$1"; FAILED=1; }
warn() { printf '  \033[33m!\033[0m %s\n' "$1"; }

FAILED=0
echo "== Kiểm tra môi trường =="

# Node >= 20 (KafkaJS + Prisma 6 yêu cầu)
if command -v node >/dev/null 2>&1; then
  NODE_MAJOR="$(node -v | sed 's/v\([0-9]*\).*/\1/')"
  if [ "$NODE_MAJOR" -ge 20 ]; then
    ok "Node $(node -v)"
  else
    fail "Node $(node -v) quá cũ, cần >= 20"
  fi
else
  fail "Chưa cài Node.js"
fi

command -v npm >/dev/null 2>&1 && ok "npm $(npm -v)" || fail "Chưa cài npm"

# Docker + compose v2
if command -v docker >/dev/null 2>&1; then
  ok "docker $(docker --version | awk '{print $3}' | tr -d ,)"
  if docker compose version >/dev/null 2>&1; then
    ok "docker compose v2"
  else
    fail "Thiếu 'docker compose' v2 (bản 'docker-compose' v1 không được hỗ trợ)"
  fi
  docker info >/dev/null 2>&1 && ok "docker daemon đang chạy" || fail "docker daemon chưa chạy"
else
  fail "Chưa cài Docker — hạ tầng Kafka bắt buộc cần Docker"
fi

# Nest CLI
if command -v nest >/dev/null 2>&1; then
  ok "Nest CLI $(nest --version)"
else
  warn "Chưa có Nest CLI, đang cài @nestjs/cli global..."
  npm install -g @nestjs/cli && ok "Đã cài Nest CLI $(nest --version)"
fi

# RAM: stack đầy đủ (Kafka + 6 app + Postgres + Grafana) cần ~6GB
if command -v free >/dev/null 2>&1; then
  TOTAL_GB=$(free -g | awk '/^Mem:/{print $2}')
  [ "$TOTAL_GB" -ge 8 ] && ok "RAM ${TOTAL_GB}GB" || warn "RAM ${TOTAL_GB}GB — nên >= 8GB, cân nhắc chạy ít service cùng lúc"
fi

echo
if [ "$FAILED" -eq 1 ]; then
  echo "==> Có lỗi môi trường, xử lý xong rồi chạy lại."
  exit 1
fi
echo "==> Môi trường OK. Bước tiếp: scripts/01-scaffold.sh"
