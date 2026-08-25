---
name: setup-kafka-nest
description: Dựng và mở rộng source cho project ecom-saga — hệ thống event-driven NestJS + Kafka theo kiến trúc Nest monorepo (apps/ + libs/), dùng Nest CLI, Prisma và KafkaJS. Dùng skill này khi người dùng muốn khởi tạo project, scaffold source, "setup source", "dựng project", thêm một service mới, thêm một shared lib, dựng hạ tầng Kafka/Postgres/Prometheus bằng docker-compose, tạo topic, thêm consumer/producer mới, thêm Outbox hoặc idempotency cho một service, hoặc hỏi "làm giai đoạn tiếp theo của roadmap". Trigger khi nghe: "setup source", "scaffold", "nest new", "nest g app", "tạo service mới", "thêm worker", "dựng kafka", "khởi tạo lại project", "giai đoạn 2/3/4".
---

# Setup source: ecom-saga (NestJS + Kafka, event-driven)

Skill này là quy trình chuẩn để dựng và mở rộng source của project. Mục tiêu học tập:
NestJS từ cơ bản đến nâng cao, và Kafka ở mức production (outbox, idempotency, saga, DLQ,
đo lường và autoscale).

## Quyết định kiến trúc đã chốt

Đọc `references/architecture.md` để biết lý do đầy đủ. Tóm tắt để không phải quyết định lại:

| Hạng mục | Lựa chọn | Lý do ngắn |
|---|---|---|
| Cấu trúc | **Nest monorepo** (`apps/` + `libs/`) | Chia sẻ code Kafka/outbox/metrics giữa service mà không publish npm package; vẫn build & deploy từng app độc lập |
| ORM | **Prisma**, mỗi service một schema + một database | Ranh giới dữ liệu rõ ràng, migrate độc lập, ép phải giao tiếp qua event |
| Kafka client | **KafkaJS** dùng trực tiếp (không qua `@nestjs/microservices`) | Kiểm soát commit offset, batch, retry — thứ abstraction của Nest che mất |
| Hạ tầng | docker-compose: Kafka KRaft, Postgres, Redis, Prometheus, Grafana, Kafka UI | Chạy được toàn bộ trên một máy |

**Không tự ý đổi các lựa chọn trên** trừ khi người dùng yêu cầu rõ ràng.

## Nguyên tắc khi làm việc trong project này

1. **Luôn dùng Nest CLI để sinh file**, không tạo file bằng tay. CLI cập nhật `nest-cli.json`,
   `tsconfig.json` paths và module imports giúp — làm tay sẽ sai path alias.
2. **Không chạy lại bước scaffold nếu `nest-cli.json` đã tồn tại.** Kiểm tra trước, nếu có rồi
   thì nhảy tới bước "Thêm service mới" hoặc bước tương ứng.
3. **Mọi lệnh chạy từ thư mục gốc project** (nơi có `nest-cli.json`), dùng cờ `--project` để
   chỉ định app đích.
4. **Bám theo roadmap 6 giai đoạn** trong `references/phases.md`. Không nhảy cóc — mỗi giai đoạn
   có tiêu chí hoàn thành riêng.

---

## Bước 0 — Kiểm tra môi trường

```bash
bash .claude/skills/setup-kafka-nest/scripts/00-prereqs.sh
```

Script kiểm tra Node >= 20, npm, Docker, và cài `@nestjs/cli` global nếu thiếu.
Nếu người dùng không có Docker, dừng lại và hỏi — hạ tầng Kafka bắt buộc cần Docker.

## Bước 1 — Scaffold workspace + apps + libs

Chỉ chạy khi **chưa có** `nest-cli.json`.

```bash
bash .claude/skills/setup-kafka-nest/scripts/01-scaffold.sh
```

Script thực hiện, theo đúng thứ tự:

```bash
# --directory nhận đường dẫn TƯƠNG ĐỐI; dựng vào thư mục tạm rồi merge vào gốc project,
# vì 'nest new' đòi thư mục đích trống mà gốc đã có .claude/, README.md
nest new ecom-saga --directory .nest-tmp --package-manager npm --skip-git --skip-install --strict

nest generate app api-gateway        # lệnh app ĐẦU TIÊN chuyển workspace sang monorepo mode
nest generate app order-service
nest generate app payment-service
nest generate app inventory-service
nest generate app notification-service
nest generate app analytics-service

nest generate library kafka          # sẽ HỎI prefix, trả lời: @lib
nest generate library outbox
nest generate library observability
nest generate library common
```

**Ba đặc tính của Nest CLI 11 mà script đã xử lý sẵn** (đã kiểm chứng thực tế, đừng
"sửa lại cho gọn"):

| Điều tưởng là đúng | Thực tế |
|---|---|
| `nest generate app x --skip-install` | ✗ `error: unknown option '--skip-install'` — lệnh `generate` không có cờ này |
| `nest generate library x --prefix @lib` | ✗ `error: unknown option '--prefix'` — prefix chỉ hỏi qua prompt |
| Chạy `nest g lib` trong script | ✗ Không phải TTY → `must have required property 'prefix'`. Script cấp pty bằng `script -qec`, không có `script` thì bạn tự gõ `@lib` khi được hỏi |

**Dọn app mặc định thừa:** `nest generate app` đầu tiên đẩy `src/` gốc thành
`apps/ecom-saga`. Script tự xoá thư mục đó, xoá entry `"ecom-saga"` khỏi `projects`
trong `nest-cli.json`, và trỏ project mặc định sang gateway:

```jsonc
{
  "monorepo": true,
  "root": "apps/api-gateway",
  "sourceRoot": "apps/api-gateway/src",
  "compilerOptions": { "tsConfigPath": "apps/api-gateway/tsconfig.app.json" },
  "projects": { /* ...không còn "ecom-saga"... */ }
}
```

**Chuẩn hoá alias:** vì prefix phụ thuộc câu trả lời prompt (mặc định là `@app`), script
tự đổi mọi alias của lib về `@lib/` ở **hai nơi** — `tsconfig.json` → `compilerOptions.paths`
**và** `package.json` → `jest.moduleNameMapper`. Quên chỗ thứ hai thì build vẫn chạy
nhưng unit test sẽ vỡ vì không resolve được `@lib/*`.

Kiểm tra lại bằng `nest build api-gateway`.

## Bước 2 — Cài dependencies

```bash
bash .claude/skills/setup-kafka-nest/scripts/02-deps.sh
```

Nhóm package và lý do có mặt:

- `kafkajs` — Kafka client
- `@prisma/client` + `prisma` (dev) — ORM & migration
- `@nestjs/config` + `joi` — cấu hình theo env, validate schema env lúc boot
- `class-validator` + `class-transformer` — ValidationPipe
- `@nestjs/swagger` — tài liệu API cho gateway
- `prom-client` — metrics
- `@opentelemetry/sdk-node` + `@opentelemetry/auto-instrumentations-node` — trace end-to-end
- `nestjs-pino` + `pino-http` — structured log, có `traceId`
- `uuid` — event id

## Bước 3 — Prisma cho từng service

```bash
bash .claude/skills/setup-kafka-nest/scripts/03-prisma.sh
```

Mỗi service có schema riêng tại `apps/<service>/prisma/schema.prisma`, sinh client riêng
vào `apps/<service>/src/generated/prisma` để tránh đụng nhau:

```prisma
generator client {
  provider = "prisma-client-js"
  output   = "../src/generated/prisma"
}

datasource db {
  provider = "postgresql"
  url      = env("ORDER_DATABASE_URL")   // mỗi service một biến env riêng
}
```

Migrate:

```bash
npx prisma migrate dev --schema apps/order-service/prisma/schema.prisma --name init
```

Các script npm tương ứng đã được thêm vào `package.json` bởi `03-prisma.sh`.

**Bắt buộc:** mọi service có consume event đều phải có model `ProcessedEvent`, mọi service có
publish event đều phải có model `OutboxEvent`. Xem snippet trong
`templates/libs/outbox/prisma-models.prisma`.

## Bước 4 — Hạ tầng

```bash
bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh up
```

Dựng Kafka (KRaft, không cần Zookeeper), Postgres, Redis, Kafka UI, Prometheus, Grafana,
kafka-exporter. Sau đó tạo sẵn topic theo kế hoạch partition trong `references/events.md`.

Cổng mặc định: Kafka `9092`, Kafka UI `8080`, Postgres `5432`, Prometheus `9090`,
Grafana `3001` (admin/admin).

## Bước 5 — Copy shared libs

Sau khi `nest g library` đã tạo khung, copy nội dung thật từ `templates/libs/` vào:

| Template | Đích | Nội dung |
|---|---|---|
| `templates/libs/kafka/` | `libs/kafka/src/` | KafkaModule, producer, base consumer có manual commit + retry + DLQ |
| `templates/libs/outbox/` | `libs/outbox/src/` | OutboxService (ghi trong transaction), OutboxPublisher (poll & publish) |
| `templates/libs/observability/` | `libs/observability/src/` | prom-client registry, hook instrumentation KafkaJS, event-loop metrics |
| `templates/libs/common/` | `libs/common/src/` | Event envelope, base DTO, exception filter, interceptor |

Nhớ export lại từ `libs/<name>/src/index.ts` để `@lib/<name>` dùng được.

---

## Các tác vụ thường gặp sau khi đã scaffold

### Thêm một service mới

```bash
nest generate app <ten-service>
```

Rồi làm đủ 4 việc, thiếu việc nào cũng sẽ vỡ ở giai đoạn sau:

1. Thêm `prisma/schema.prisma` + biến `<TEN>_DATABASE_URL` vào `.env` và `env.validation.ts`
2. Import `KafkaModule`, `ObservabilityModule` vào `AppModule` của service
3. Thêm database vào `infra/docker-compose.yml` (hoặc tạo schema mới trong Postgres chung)
4. Thêm service vào `scrape_configs` của `infra/prometheus.yml`

### Thêm resource / module trong một service

```bash
nest generate resource orders --project order-service
nest generate module   kafka-consumers --project order-service
nest generate service  order-created.consumer --project order-service --flat
```

### Thêm một consumer mới

1. Đăng ký event vào catalog `references/events.md` **trước khi viết code** (tên topic, key, schema, partition)
2. Kế thừa `BaseKafkaConsumer` từ `@lib/kafka` — đã có sẵn manual commit, retry topic, DLQ
3. Bọc handler bằng `IdempotencyService.once(eventId, fn)` từ `@lib/common`
4. Thêm panel lag cho consumer group mới vào Grafana dashboard

### Thêm một event mới được publish

1. Khai báo trong `references/events.md`
2. Ghi qua `OutboxService.emit()` **trong cùng transaction** với thay đổi dữ liệu — tuyệt đối
   không gọi `producer.send()` trực tiếp trong business logic
3. Tạo topic: `bash scripts/04-infra.sh create-topic <name> <partitions>`

### Chạy dev

```bash
npm run start:dev order-service      # nest start --watch order-service
npm run start:dev api-gateway
```

---

## Tài liệu tham chiếu

Đọc file tương ứng khi cần chi tiết, không nhồi hết vào một lần:

- `references/architecture.md` — ranh giới service, vì sao chọn monorepo, cấu trúc thư mục đích
- `references/phases.md` — roadmap 6 giai đoạn, tiêu chí hoàn thành từng giai đoạn
- `references/events.md` — event catalog, quy ước đặt tên, envelope schema, kế hoạch partition
- `references/metrics.md` — metric cần đo, cách đo, bảng chẩn đoán, công thức tính số worker
- `references/kafka-patterns.md` — outbox, idempotency, saga, retry/DLQ, rebalance, autoscale

## Tiêu chí "setup xong"

Chạy `bash .claude/skills/setup-kafka-nest/scripts/verify.sh`. Phải pass hết:

- [ ] `nest build` thành công cho toàn bộ app
- [ ] `docker compose ps` — mọi service healthy
- [ ] Kafka UI truy cập được, thấy đủ topic đã khai báo
- [ ] `npx prisma migrate status` sạch cho mọi service
- [ ] `curl localhost:3000/health` trả 200
- [ ] Prometheus target đều `UP`
