# Kiến trúc ecom-saga

## Vì sao chọn Nest monorepo

Ba lựa chọn đã cân nhắc:

| Phương án | Ưu | Nhược | Kết luận |
|---|---|---|---|
| Monolith rồi tách dần | Học NestJS thuần trước | Trì hoãn phần Kafka — thứ bạn muốn học | Dùng làm **Giai đoạn 1** bên trong monorepo, không phải cấu trúc riêng |
| Nhiều repo độc lập | Giống production nhất | Lặp code Kafka/outbox/metrics ở 6 nơi; sửa một chỗ phải copy 6 lần; setup chậm | Loại |
| **Nest monorepo** | `libs/` dùng chung, `nest build <app>` ra bundle riêng cho từng service, deploy độc lập được | Cùng `node_modules`, dễ vô tình import chéo giữa app | **Chọn** |

Rủi ro "import chéo giữa các app" xử lý bằng quy tắc: **app không bao giờ import từ app khác,
chỉ import từ `@lib/*`**. Vi phạm quy tắc này là mất hết ý nghĩa của microservice.

## Sơ đồ luồng

```
                    ┌──────────────┐
   HTTP ──────────► │ api-gateway  │  REST + JWT + Swagger, không chứa business logic
                    └──────┬───────┘
                           │ HTTP nội bộ (chỉ cho lệnh đồng bộ) / hoặc publish trực tiếp
                    ┌──────▼───────┐
                    │order-service │──┐
                    └──────────────┘  │ outbox ──► Kafka
                                      │
   Kafka topics ──────────────────────┴─────────────────────────
       │                    │                      │
       ▼                    ▼                      ▼
 payment-service     inventory-service     notification-service
       │                    │                      │
       └────── publish event ngược lại ────────────┘
                           │
                    ┌──────▼─────────┐
                    │analytics-service│ consume TẤT CẢ, build read model (CQRS)
                    └────────────────┘
```

## Ranh giới service

| Service | Sở hữu dữ liệu | Publish | Consume |
|---|---|---|---|
| `api-gateway` | không | không | không (chỉ query read model) |
| `order-service` | Order, OrderItem | `order.created/confirmed/cancelled` | `payment.*`, `inventory.*` |
| `payment-service` | Payment, Transaction | `payment.succeeded/failed/refunded` | `payment.requested` |
| `inventory-service` | Product, Stock, Reservation | `inventory.reserved/reservation-failed/released` | `inventory.reserve-requested` |
| `notification-service` | Notification log | không | `notification.requested`, `order.*` |
| `analytics-service` | Read model (CQRS) | không | tất cả topic |

Quy tắc bất di bất dịch:

1. **Một service = một database.** Không JOIN chéo service. Cần dữ liệu của service khác thì
   nghe event và giữ bản sao cục bộ.
2. **Không gọi HTTP đồng bộ giữa các service nghiệp vụ.** Mọi giao tiếp qua event. Gọi đồng bộ
   là tạo lại monolith với thêm độ trễ mạng.
3. **Publish chỉ qua outbox.** Không có ngoại lệ.
4. **Consume phải idempotent.** Không có ngoại lệ.

## Cấu trúc thư mục đích

```
ecom-saga/
├── .claude/skills/setup-kafka-nest/   # skill này
├── apps/
│   ├── api-gateway/
│   │   └── src/{main.ts, app.module.ts, auth/, orders/}
│   ├── order-service/
│   │   ├── prisma/schema.prisma
│   │   └── src/
│   │       ├── main.ts
│   │       ├── orders/                # domain: entity, service, use-case
│   │       ├── consumers/             # kế thừa BaseKafkaConsumer
│   │       ├── saga/                  # orchestrator (Giai đoạn 4)
│   │       └── generated/prisma/      # client sinh bởi Prisma, gitignore
│   ├── payment-service/
│   ├── inventory-service/
│   ├── notification-service/
│   └── analytics-service/
├── libs/
│   ├── kafka/          # producer, base consumer, admin, config
│   ├── outbox/         # OutboxService + OutboxPublisher
│   ├── observability/  # metrics, tracing, logger
│   └── common/         # envelope, idempotency, filter, interceptor, dto
├── infra/              # docker-compose, prometheus, grafana, topics.txt
├── nest-cli.json
└── package.json
```

## Cổng dịch vụ

| Service | HTTP | Metrics |
|---|---|---|
| api-gateway | 3000 | 9464 |
| order-service | — | 9465 |
| payment-service | — | 9466 |
| inventory-service | — | 9467 |
| notification-service | — | 9468 |
| analytics-service | 3002 | 9469 |

Hạ tầng: Kafka 9092 · Kafka UI 8080 · Postgres 5432 · Redis 6379 ·
Prometheus 9090 · Grafana 3001 · Jaeger 16686
