# ecom-saga

Hệ thống đặt hàng event-driven bằng **NestJS + Kafka**, dùng làm project học từ cơ bản
đến production-grade: NestJS chuyên sâu, Kafka thật (outbox, idempotency, saga, DLQ),
và đo lường / autoscale worker.

## Bắt đầu

Project đi kèm một skill Claude tại `.claude/skills/setup-kafka-nest/` lo toàn bộ việc
dựng và mở rộng source. Trong Cowork/Claude Code, chỉ cần nói:

> "setup source cho project này"

hoặc chạy tay theo thứ tự:

```bash
bash .claude/skills/setup-kafka-nest/scripts/00-prereqs.sh   # kiểm tra môi trường
bash .claude/skills/setup-kafka-nest/scripts/01-scaffold.sh  # nest new + 6 app + 4 lib
bash .claude/skills/setup-kafka-nest/scripts/02-deps.sh      # dependencies + npm scripts
bash .claude/skills/setup-kafka-nest/scripts/03-prisma.sh    # schema riêng từng service
npm run infra:up                                             # Kafka, Postgres, Grafana...
npm run prisma:order:migrate -- --name init
npm run verify                                               # kiểm tra đã xong chưa
```

## Kiến trúc

Nest monorepo: 6 app trong `apps/`, 4 thư viện dùng chung trong `libs/`, giao tiếp
hoàn toàn qua Kafka, mỗi service một database riêng.

```
api-gateway ─► order-service ─┬─► payment-service
                              ├─► inventory-service
                              ├─► notification-service
                              └─► analytics-service (CQRS read model)
```

Chi tiết: [`architecture.md`](.claude/skills/setup-kafka-nest/references/architecture.md)

## Lộ trình học

| Giai đoạn | Nội dung | Tiêu chí hoàn thành |
|---|---|---|
| 1 | NestJS thuần: DI, pipe, guard, interceptor, Prisma, test | Giải thích được thứ tự chạy của Pipe/Guard/Interceptor |
| 2 | Kafka cơ bản: partition, consumer group, offset, rebalance | Giải thích bằng quan sát của mình, không phải định nghĩa |
| 3 | Kafka nghiêm túc: outbox, idempotency, retry/DLQ, manual commit | Kill service bất kỳ lúc nào, dữ liệu vẫn nhất quán |
| 4 | Saga: choreography rồi orchestration, compensating transaction | Không đơn nào kẹt vĩnh viễn khi một service chết |
| 5 | CQRS: read model, replay từ đầu, WebSocket realtime | Dựng lại read model chỉ từ Kafka |
| 6 | Production: Schema Registry, OTel, k6, autoscale, CI | Trả lời được "chịu được bao nhiêu req/s" bằng số đo |

Chi tiết checklist: [`phases.md`](.claude/skills/setup-kafka-nest/references/phases.md)

## Tài liệu

- [`architecture.md`](.claude/skills/setup-kafka-nest/references/architecture.md) — ranh giới service, cấu trúc thư mục
- [`phases.md`](.claude/skills/setup-kafka-nest/references/phases.md) — roadmap 6 giai đoạn
- [`events.md`](.claude/skills/setup-kafka-nest/references/events.md) — event catalog, partition key, schema
- [`kafka-patterns.md`](.claude/skills/setup-kafka-nest/references/kafka-patterns.md) — outbox, idempotency, saga, DLQ, rebalance
- [`metrics.md`](.claude/skills/setup-kafka-nest/references/metrics.md) — đo gì, đo bằng cách nào, bảng chẩn đoán

## Cổng dịch vụ

| | URL |
|---|---|
| API Gateway | http://localhost:3000 (Swagger `/docs`) |
| Kafka UI | http://localhost:8080 |
| Grafana | http://localhost:3001 (admin/admin) |
| Prometheus | http://localhost:9090 |
| Jaeger | http://localhost:16686 |

## Lệnh hay dùng

```bash
npm run start:dev order-service        # chạy 1 service ở chế độ watch
npm run build:all                      # build toàn bộ app
npm run verify                         # health check toàn hệ thống

bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh lag order-workers
bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh tail order.created
bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh topics
```

## Bốn quy tắc không được vi phạm

1. **Một service = một database.** Không JOIN chéo service.
2. **Publish chỉ qua Outbox**, trong cùng transaction với thay đổi dữ liệu.
3. **Mọi consumer phải idempotent.** Kafka là at-least-once.
4. **App không import từ app khác**, chỉ import từ `@lib/*`.
