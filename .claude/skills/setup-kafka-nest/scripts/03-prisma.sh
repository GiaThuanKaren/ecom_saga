#!/usr/bin/env bash
# Tạo schema Prisma riêng cho từng service + .env mẫu.
# Mỗi service = 1 database riêng => ranh giới dữ liệu rõ ràng, buộc giao tiếp qua event.
set -euo pipefail

[ -f nest-cli.json ] || { echo "Chưa scaffold. Chạy 01-scaffold.sh trước."; exit 1; }

SKILL_DIR=".claude/skills/setup-kafka-nest"
SERVICES=(order-service payment-service inventory-service notification-service analytics-service)

info() { printf '\n\033[36m==> %s\033[0m\n' "$1"; }

# Model dùng chung cho mọi service (outbox + idempotency)
SHARED_MODELS="$(cat "$SKILL_DIR/templates/libs/outbox/prisma-models.prisma")"

for svc in "${SERVICES[@]}"; do
  DIR="apps/$svc/prisma"
  ENV_VAR="$(echo "${svc%-service}" | tr '[:lower:]' '[:upper:]')_DATABASE_URL"

  if [ -f "$DIR/schema.prisma" ]; then
    echo "  bỏ qua $svc (schema đã tồn tại)"
    continue
  fi

  info "Prisma schema cho $svc  (env: $ENV_VAR)"
  mkdir -p "$DIR"
  cat > "$DIR/schema.prisma" <<EOF
// Schema riêng của $svc. KHÔNG tham chiếu bảng của service khác.
// Client sinh vào src/generated/prisma để các service không đụng nhau.

generator client {
  provider = "prisma-client-js"
  output   = "../src/generated/prisma"
}

datasource db {
  provider = "postgresql"
  url      = env("$ENV_VAR")
}

$SHARED_MODELS
EOF
done

# --- .env mẫu --------------------------------------------------------------
if [ ! -f .env.example ]; then
  info "Tạo .env.example"
  cat > .env.example <<'EOF'
NODE_ENV=development
LOG_LEVEL=debug

# --- HTTP ---
GATEWAY_PORT=3000
METRICS_PORT=9464

# --- Kafka ---
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=ecom-saga
KAFKA_SSL=false
# Số partition xử lý song song trong MỘT process. Tăng khi ELU thấp mà lag cao.
KAFKA_CONCURRENCY=4
KAFKA_SESSION_TIMEOUT_MS=30000
KAFKA_HEARTBEAT_INTERVAL_MS=3000
# Trần thời gian xử lý 1 batch; vượt là bị coi là chết và rebalance.
KAFKA_MAX_POLL_INTERVAL_MS=300000
KAFKA_RETRY_MAX_ATTEMPTS=3

# --- Databases (mỗi service một DB) ---
ORDER_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/order_db?schema=public
PAYMENT_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/payment_db?schema=public
INVENTORY_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/inventory_db?schema=public
NOTIFICATION_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/notification_db?schema=public
ANALYTICS_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/analytics_db?schema=public

# --- Redis ---
REDIS_URL=redis://localhost:6379

# --- Outbox publisher ---
OUTBOX_POLL_INTERVAL_MS=500
OUTBOX_BATCH_SIZE=100

# --- Tracing ---
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
OTEL_SERVICE_NAME=ecom-saga

# --- Auth ---
JWT_SECRET=doi-cai-nay-di
JWT_EXPIRES_IN=1h
EOF
  [ -f .env ] || cp .env.example .env
fi

info "Xong. Chạy migrate sau khi Postgres đã lên:"
echo "  npm run infra:up"
for svc in "${SERVICES[@]}"; do
  echo "  npm run prisma:${svc%-service}:migrate -- --name init"
done
