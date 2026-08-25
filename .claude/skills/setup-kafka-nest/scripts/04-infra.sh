#!/usr/bin/env bash
# Quản lý hạ tầng local: Kafka, Postgres, Redis, Prometheus, Grafana, Jaeger.
#
#   04-infra.sh up                       dựng hạ tầng + tạo topic
#   04-infra.sh down                     dừng (giữ dữ liệu)
#   04-infra.sh reset                    xoá sạch cả volume
#   04-infra.sh topics                   liệt kê topic
#   04-infra.sh create-topic <ten> <n>   tạo 1 topic
#   04-infra.sh lag <consumer-group>     xem lag theo từng partition
#   04-infra.sh groups                   liệt kê consumer group
#   04-infra.sh tail <topic>             đọc message mới của topic
set -euo pipefail

SKILL_DIR=".claude/skills/setup-kafka-nest"
TEMPLATES="$SKILL_DIR/templates/infra"
INFRA_DIR="infra"
COMPOSE="docker compose -f $INFRA_DIR/docker-compose.yml"
KAFKA_EXEC="docker exec ecom-kafka"
BOOTSTRAP="localhost:19092"   # listener nội bộ giữa các container

info() { printf '\n\033[36m==> %s\033[0m\n' "$1"; }

sync_templates() {
  mkdir -p "$INFRA_DIR/grafana/provisioning/datasources" "$INFRA_DIR/grafana/provisioning/dashboards"
  for f in docker-compose.yml prometheus.yml postgres-init.sh topics.txt; do
    [ -f "$INFRA_DIR/$f" ] || cp "$TEMPLATES/$f" "$INFRA_DIR/$f"
  done
  chmod +x "$INFRA_DIR/postgres-init.sh" 2>/dev/null || true
  [ -f "$INFRA_DIR/grafana/provisioning/datasources/prometheus.yml" ] || \
    cp "$TEMPLATES/grafana-datasource.yml" "$INFRA_DIR/grafana/provisioning/datasources/prometheus.yml"
}

wait_for_kafka() {
  info "Chờ Kafka sẵn sàng"
  for i in $(seq 1 40); do
    if $KAFKA_EXEC /opt/kafka/bin/kafka-broker-api-versions.sh \
         --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; then
      echo "  Kafka OK sau ${i}0s"
      return 0
    fi
    sleep 3
  done
  echo "  Kafka không lên sau 120s. Xem log: $COMPOSE logs kafka"
  exit 1
}

create_topic() {
  local name="$1" parts="${2:-12}"
  $KAFKA_EXEC /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$parts" \
    --replication-factor 1 >/dev/null
  printf '  %-34s %s partition\n' "$name" "$parts"
}

create_all_topics() {
  info "Tạo topic theo infra/topics.txt"
  # Bỏ dòng comment và dòng trống
  grep -vE '^\s*(#|$)' "$INFRA_DIR/topics.txt" | while read -r name parts; do
    create_topic "$name" "$parts"
  done
}

CMD="${1:-up}"
case "$CMD" in
  up)
    sync_templates
    info "Khởi động hạ tầng"
    $COMPOSE up -d
    wait_for_kafka
    create_all_topics
    cat <<'EOF'

  Kafka UI    http://localhost:8080
  Prometheus  http://localhost:9090
  Grafana     http://localhost:3001   (admin / admin)
  Jaeger      http://localhost:16686
  Postgres    localhost:5432          (postgres / postgres)

Tiếp theo: chạy migrate cho từng service
  npm run prisma:order:migrate -- --name init
EOF
    ;;

  down)  $COMPOSE down ;;
  reset)
    read -r -p "Xoá TOÀN BỘ dữ liệu Kafka + Postgres? (yes/no) " a
    [ "$a" = "yes" ] && $COMPOSE down -v || echo "Đã huỷ."
    ;;
  topics)
    $KAFKA_EXEC /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
    ;;
  create-topic)
    create_topic "${2:?thiếu tên topic}" "${3:-12}"
    ;;
  describe-topic)
    $KAFKA_EXEC /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
      --describe --topic "${2:?thiếu tên topic}"
    ;;
  groups)
    $KAFKA_EXEC /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list
    ;;
  lag)
    # Cột LAG theo từng partition. Lag dồn vào 1-2 partition = hot key,
    # thêm worker sẽ KHÔNG cứu được — phải đổi partition key.
    $KAFKA_EXEC /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
      --describe --group "${2:?thiếu consumer group}"
    ;;
  tail)
    $KAFKA_EXEC /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" \
      --topic "${2:?thiếu tên topic}" --property print.key=true --property print.headers=true
    ;;
  *)
    sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
