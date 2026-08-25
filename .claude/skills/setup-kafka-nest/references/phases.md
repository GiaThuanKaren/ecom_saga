# Roadmap 6 giai đoạn

Mỗi giai đoạn có **tiêu chí hoàn thành** rõ ràng. Không sang giai đoạn sau khi chưa
đạt tiêu chí — phần lớn người học Kafka sai ở chỗ nhảy vào microservices khi chưa
nắm chắc NestJS.

Mỗi giai đoạn kết thúc bằng một git tag: `git tag phase-1` ... để sau này so sánh
và để kể lại được quá trình khi phỏng vấn.

---

## Giai đoạn 1 — NestJS thuần, chưa có Kafka

**Chỉ làm trong `apps/order-service`.** Mục tiêu: hiểu vì sao NestJS làm mọi thứ qua DI container.

- [ ] Module / Provider / Custom provider (`useFactory`, `useClass`, `useValue`)
- [ ] Injection scope: `DEFAULT` vs `REQUEST` vs `TRANSIENT` — và cái giá của REQUEST scope
- [ ] `ValidationPipe` toàn cục + `class-validator`, custom pipe tự viết
- [ ] Guard + JWT + RBAC bằng custom decorator (`@Roles()` + `Reflector`)
- [ ] Interceptor: logging, transform response, timeout
- [ ] Exception filter toàn cục, chuẩn hoá error response
- [ ] `ConfigModule` + validate schema env bằng Joi lúc boot (fail fast)
- [ ] Prisma: model, migration, transaction, `$transaction` interactive
- [ ] Unit test service (mock Prisma) + e2e test controller (`supertest`)

**Tiêu chí hoàn thành:** CRUD đơn hàng chạy đủ, coverage > 60%, và bạn giải thích được
sự khác nhau giữa Pipe / Guard / Interceptor / Middleware chạy theo thứ tự nào.

---

## Giai đoạn 2 — Kafka cơ bản, tách service

- [ ] `npm run infra:up`, xem topic trên Kafka UI
- [ ] Viết producer thô bằng KafkaJS (chưa dùng outbox) — publish `order.created`
- [ ] `inventory-service` và `notification-service` cùng consume topic đó ở **hai
      consumer group khác nhau** → quan sát: cả hai đều nhận được message
- [ ] Đổi thành **cùng một group** → quan sát: mỗi message chỉ một bên nhận
- [ ] Chạy 2 instance cùng group → xem partition được chia lại (rebalance)
- [ ] Dùng `04-infra.sh lag <group>` để nhìn offset di chuyển

**Bài tập bắt buộc:** giết một consumer giữa lúc đang xử lý, quan sát message bị xử lý lại.
Đây là trải nghiệm trực tiếp về at-least-once — nền tảng cho toàn bộ giai đoạn 3.

**Tiêu chí hoàn thành:** giải thích được partition / consumer group / offset / rebalance
bằng chính quan sát của mình, không phải bằng định nghĩa đọc được.

---

## Giai đoạn 3 — Kafka nghiêm túc (phần lấy kinh nghiệm thật)

- [ ] **Partition key = `orderId`** — kiểm chứng bằng cách publish 100 event của cùng 1 đơn,
      xác nhận tất cả vào cùng một partition và được xử lý đúng thứ tự
- [ ] **Idempotent consumer** — bảng `ProcessedEvent`, `IdempotencyService.once()`
- [ ] **Transactional Outbox** — chuyển toàn bộ publish sang `OutboxService.emit(tx, ...)`
- [ ] Kiểm chứng outbox: kill service ngay sau khi commit DB, xác nhận event vẫn được
      publish khi service khởi động lại
- [ ] **Retry topic + DLQ** với `BaseKafkaConsumer`; consumer của `.retry` có backoff
- [ ] **Manual resolve offset** (`eachBatchAutoResolve: false`), hiểu vì sao mặc định gây mất message
- [ ] **Graceful shutdown** — `enableShutdownHooks()`, kiểm chứng bằng SIGTERM giữa lúc xử lý
- [ ] Tạo một message độc (payload sai schema) → xác nhận nó vào DLQ mà không chặn partition

**Tiêu chí hoàn thành:** kill service bất kỳ lúc nào, ở bất kỳ điểm nào, dữ liệu vẫn nhất quán
và không có event nào biến mất.

---

## Giai đoạn 4 — Saga

Luồng thành công:

```
order.created → payment.requested → payment.succeeded
              → inventory.reserve-requested → inventory.reserved → order.confirmed
```

Luồng bù trừ khi thanh toán thất bại:

```
payment.failed → inventory.released → order.cancelled
```

- [ ] Làm bản **choreography** trước (mỗi service tự nghe và phản ứng)
- [ ] Nhận ra vấn đề: không ai nhìn được toàn cảnh, debug rất khổ
- [ ] Làm lại bản **orchestration** (`order-service` giữ state machine của saga)
- [ ] Bảng `SagaInstance` lưu trạng thái + `correlationId`
- [ ] **Timeout**: saga treo quá 5 phút → tự động bù trừ
- [ ] Test: giả lập payment-service chết giữa saga, xác nhận không có đơn nào kẹt vĩnh viễn

**Tiêu chí hoàn thành:** viết được so sánh choreography vs orchestration dựa trên việc
bạn đã làm cả hai, không phải đọc blog.

---

## Giai đoạn 5 — CQRS + read model

- [ ] `analytics-service` consume mọi topic, dựng read model
- [ ] Read model tối ưu cho đọc: bảng `OrderSummary` phẳng, không JOIN
- [ ] Gateway query read model thay vì gọi order-service
- [ ] WebSocket gateway: push cập nhật trạng thái đơn realtime về client
- [ ] **Replay**: xoá read model, reset offset về `earliest`, dựng lại từ đầu
      → đây là siêu năng lực của event sourcing, phải tự tay làm một lần
- [ ] Xử lý eventual consistency ở UI: tạo đơn xong query ngay có thể chưa thấy

**Tiêu chí hoàn thành:** dựng lại được toàn bộ read model từ Kafka mà không cần đụng tới
database của các service khác.

---

## Giai đoạn 6 — Production-grade

- [ ] **Schema Registry + Avro** (hoặc Protobuf): versioning event, kiểm tra tương thích
- [ ] Thêm field mới vào event mà consumer cũ vẫn chạy → chứng minh backward compatible
- [ ] **OpenTelemetry**: nhét `traceparent` vào Kafka header, xem trace xuyên service trên Jaeger
- [ ] **Prometheus + Grafana**: dashboard đủ lag, latency p99, ELU, DLQ rate
- [ ] **Load test bằng k6**: tìm điểm gãy, đo `processing_time` thật
- [ ] **Autoscale**: `templates/ops/autoscaler.js` với PM2, hoặc KEDA nếu có k8s
- [ ] **CI**: GitHub Actions — lint, test, build, docker build
- [ ] Viết `docs/postmortem.md` cho một sự cố bạn tự tạo ra

**Tiêu chí hoàn thành:** có số liệu thật để trả lời "hệ thống chịu được bao nhiêu req/s,
nghẽn ở đâu, và cần bao nhiêu worker" — bằng con số đo được, không phải ước lượng.

---

## Ghi chép

Sau mỗi giai đoạn, viết vào `docs/phase-N.md`:

1. Vấn đề gặp phải (cụ thể, kèm log lỗi)
2. Cách chẩn đoán — nhìn metric nào, chạy lệnh gì
3. Cách sửa, và **vì sao** cách đó đúng
4. Điều bạn hiểu sai lúc đầu

Phần 4 là phần giá trị nhất khi phỏng vấn. Không ai hỏi bạn đã đọc gì; người ta hỏi
bạn đã sai thế nào và học được gì.
