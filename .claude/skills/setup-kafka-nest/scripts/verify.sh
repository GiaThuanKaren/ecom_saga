#!/usr/bin/env bash
# Kiểm tra "setup đã xong chưa". Không dừng ở lỗi đầu tiên — chạy hết rồi tổng kết.
set -uo pipefail

PASS=0; FAIL=0
ok()   { printf '  \033[32m✓\033[0m %s\n' "$1"; PASS=$((PASS+1)); }
bad()  { printf '  \033[31m✗\033[0m %s\n' "$1"; FAIL=$((FAIL+1)); }
skip() { printf '  \033[90m-\033[0m %s (bỏ qua)\n' "$1"; }

echo "== Cấu trúc workspace =="
[ -f nest-cli.json ] && ok "nest-cli.json" || bad "thiếu nest-cli.json"
for d in apps libs infra; do
  [ -d "$d" ] && ok "$d/" || bad "thiếu $d/"
done
for lib in kafka outbox observability common; do
  [ -d "libs/$lib" ] && ok "libs/$lib" || bad "thiếu libs/$lib"
done
[ -f .env ] && ok ".env" || bad "thiếu .env (copy từ .env.example)"

echo
echo "== Path alias =="
if [ -f tsconfig.json ]; then
  for lib in kafka outbox observability common; do
    grep -q "@lib/$lib" tsconfig.json && ok "alias @lib/$lib" || bad "thiếu alias @lib/$lib trong tsconfig.json"
  done
fi

echo
echo "== Build =="
if [ -d node_modules ]; then
  for app in api-gateway order-service payment-service inventory-service notification-service analytics-service; do
    if [ -d "apps/$app" ]; then
      if npx nest build "$app" >/tmp/build-$app.log 2>&1; then
        ok "build $app"
      else
        bad "build $app — xem /tmp/build-$app.log"
      fi
    fi
  done
else
  skip "build (chưa npm install)"
fi

echo
echo "== Hạ tầng =="
if docker info >/dev/null 2>&1; then
  for c in ecom-kafka ecom-postgres ecom-prometheus ecom-grafana ecom-kafka-ui; do
    if [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = "true" ]; then
      ok "container $c"
    else
      bad "container $c chưa chạy"
    fi
  done

  if docker exec ecom-kafka /opt/kafka/bin/kafka-topics.sh \
       --bootstrap-server localhost:19092 --list >/tmp/topics.txt 2>/dev/null; then
    EXPECTED=$(grep -vcE '^\s*(#|$)' infra/topics.txt 2>/dev/null || echo 0)
    ACTUAL=$(grep -vc '^__' /tmp/topics.txt)
    if [ "$ACTUAL" -ge "$EXPECTED" ]; then
      ok "topic: $ACTUAL/$EXPECTED đã tạo"
    else
      bad "topic: chỉ có $ACTUAL/$EXPECTED — chạy 04-infra.sh up"
    fi
  else
    bad "không truy vấn được topic từ Kafka"
  fi
else
  skip "kiểm tra hạ tầng (docker chưa chạy)"
fi

echo
echo "== Prisma =="
for svc in order payment inventory notification analytics; do
  SCHEMA="apps/${svc}-service/prisma/schema.prisma"
  if [ -f "$SCHEMA" ]; then
    grep -q "model ProcessedEvent" "$SCHEMA" && ok "$svc: có ProcessedEvent (idempotency)" \
      || bad "$svc: THIẾU model ProcessedEvent"
    grep -q "model OutboxEvent" "$SCHEMA" && ok "$svc: có OutboxEvent" \
      || bad "$svc: THIẾU model OutboxEvent"
  else
    bad "thiếu $SCHEMA"
  fi
done

echo
echo "== Endpoint =="
if command -v curl >/dev/null 2>&1; then
  curl -sf -o /dev/null localhost:3000/health && ok "gateway /health" || skip "gateway /health (app chưa chạy)"
  curl -sf -o /dev/null localhost:9090/-/ready && ok "prometheus ready" || skip "prometheus"
  if curl -sf localhost:9090/api/v1/targets >/tmp/targets.json 2>/dev/null; then
    DOWN=$(grep -o '"health":"down"' /tmp/targets.json | wc -l)
    [ "$DOWN" -eq 0 ] && ok "mọi prometheus target UP" || bad "$DOWN target đang DOWN"
  fi
fi

echo
printf '\033[1m%s pass, %s fail\033[0m\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ] || exit 1
