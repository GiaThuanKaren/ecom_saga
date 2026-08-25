# Kafka patterns

Năm pattern bắt buộc trong project này, kèm lý do và cái bẫy thường gặp.

## 1. Transactional Outbox

**Vấn đề (dual-write):** business logic cần ghi DB *và* publish Kafka. Không transaction
nào bao được cả hai. Crash ở giữa → dữ liệu và event lệch nhau vĩnh viễn.

```
prisma.order.create()   ✓ thành công
producer.send()         ✗ Kafka down
=> đơn tồn tại nhưng không ai biết. Kho không giữ hàng, khách không nhận thông báo.
```

**Giải:** ghi event vào bảng `outbox_events` trong cùng transaction. Một publisher riêng
poll bảng đó rồi publish.

```ts
await this.prisma.$transaction(async (tx) => {
  const order = await tx.order.create({ data: {...} });
  await this.outbox.emit(tx, {           // tx, KHÔNG phải prisma
    topic: 'order.created',
    eventType: 'OrderCreated',
    partitionKey: order.id,
    aggregateType: 'Order',
    aggregateId: order.id,
    correlationId: ctx.correlationId,
    payload: { orderId: order.id, totalAmount: order.total },
  });
});
```

**Cái giá:** publish trở thành at-least-once → consumer bắt buộc idempotent.
Và thêm độ trễ bằng `OUTBOX_POLL_INTERVAL_MS`.

**Bẫy:** nhiều instance cùng poll một bảng sẽ publish trùng. Bắt buộc dùng
`FOR UPDATE SKIP LOCKED`.

**Nâng cấp:** thay polling bằng CDC (Debezium đọc WAL của Postgres) — độ trễ mili-giây,
không tạo tải poll lên DB.

## 2. Idempotent consumer

Kafka bảo đảm **at-least-once**. Message sẽ lặp khi: rebalance, consumer chết trước lúc
commit, producer retry, outbox publish lại. Không có lớp này thì autoscale = sinh dữ liệu trùng.

```ts
await this.idempotency.once(
  this.prisma,
  { eventId: event.eventId, consumerGroup: 'payment-processor', eventType: event.eventType },
  async (tx) => {
    await tx.payment.create({ data: {...} });   // chạy trong cùng transaction
  },
);
```

**Bẫy chí mạng:** đánh dấu `processed` ngoài transaction của business logic.
- Đánh dấu **trước**, crash giữa chừng → event coi như đã xử lý nhưng thực ra chưa → **mất dữ liệu**
- Đánh dấu **sau**, crash giữa chừng → xử lý lại → **trùng dữ liệu**

Chỉ có một chỗ đúng: **bên trong cùng một transaction**.

**Dọn dẹp:** `processed_events` sẽ phình. Xoá bản ghi cũ hơn retention của topic (7 ngày)
bằng cron — cũ hơn retention thì event không thể được giao lại nữa.

## 3. Manual offset resolve

Mặc định KafkaJS commit cả batch sau khi `eachBatch` trả về. Crash giữa batch → offset
vẫn tiến → **mất message**.

```ts
await consumer.run({
  eachBatchAutoResolve: false,          // ← điểm mấu chốt
  partitionsConsumedConcurrently: 4,
  eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
    for (const message of batch.messages) {
      if (!isRunning() || isStale()) break;   // rebalance rồi, dừng ngay
      await handle(message);
      resolveOffset(message.offset);          // chỉ đánh dấu sau khi XONG
      await heartbeat();                      // batch dài mà không heartbeat = bị đá khỏi group
    }
  },
});
```

## 4. Retry topic + DLQ

**Không retry tại chỗ.** Một message độc sẽ chặn cả partition, kéo lag của mọi message
phía sau nó.

```
order.created  ──lỗi──►  order.created.retry  ──lỗi hết lượt──►  order.created.dlq
                                │
                        consumer tự delay (backoff) rồi xử lý lại
```

Consumer của `.retry` nên backoff bằng `consumer.pause()` + `setTimeout` + `consumer.resume()`,
không dùng `await sleep()` trong handler (sẽ vượt `maxPollInterval`).

**Nguyên tắc:** không bao giờ drop message im lặng. Vào DLQ kèm header `x-error`,
`x-retry-count`, `x-original-topic`, và có alert khi DLQ rate tăng.

**Phân loại lỗi trước khi retry:**

| Loại lỗi | Ví dụ | Xử lý |
|---|---|---|
| Tạm thời | DB timeout, HTTP 503 | Retry có backoff |
| Vĩnh viễn | Payload sai schema, không tìm thấy record | Vào DLQ ngay, retry vô nghĩa |
| Nghiệp vụ | Số dư không đủ | Không phải lỗi — publish event `payment.failed` |

Retry một lỗi vĩnh viễn 3 lần chỉ làm chậm hệ thống mà kết quả không đổi.

## 5. Saga

**Choreography** — mỗi service tự nghe và phản ứng. Không có điểm điều phối trung tâm.

- Ưu: không có single point of failure, thêm service mới không phải sửa ai
- Nhược: **không ai nhìn được toàn cảnh**. Debug "đơn này đang kẹt ở đâu" cực khổ

**Orchestration** — một service giữ state machine, ra lệnh cho các service khác.

- Ưu: luồng nằm ở một chỗ, đọc được, test được, có timeout tập trung
- Nhược: orchestrator trở thành điểm nghẽn và điểm chết

Project này làm **cả hai** ở Giai đoạn 4 — làm choreography trước để tự cảm nhận nỗi đau
debug, rồi mới chuyển sang orchestration.

**Compensating transaction** không phải rollback. Không thể "undo" một khoản tiền đã trừ;
chỉ có thể tạo một giao dịch hoàn tiền mới. Mỗi bước forward phải có bước bù trừ tương ứng:

| Bước | Bù trừ |
|---|---|
| `payment.succeeded` | `payment.refunded` |
| `inventory.reserved` | `inventory.released` |
| `order.confirmed` | `order.cancelled` |

**Bắt buộc có timeout.** Saga treo vì một service không bao giờ trả lời là tình huống
thực tế nhất. Không có timeout thì đơn hàng kẹt vĩnh viễn và giữ tồn kho mãi mãi.

## 6. Rebalance và autoscale

Rebalance là **stop-the-world**: mỗi lần thêm/bớt worker, cả consumer group dừng vài giây.

| Vấn đề | Xử lý |
|---|---|
| Scale liên tục (flapping) | Cooldown: scale up 60s, scale down 300s |
| Rebalance khi restart deploy | Static membership (`group.instance.id`) + `sessionTimeout` đủ dài |
| Rebalance dừng toàn bộ group | Chuyển sang `@confluentinc/kafka-javascript` để dùng cooperative-sticky assignor |
| Vượt `maxPollInterval` | Giảm `maxBytesPerPartition`, không phải tăng bừa timeout |

**Trần scale cứng:** một partition chỉ gán cho đúng 1 consumer trong group. Topic 6
partition thì worker thứ 7 ngồi không.

**Thứ tự tối ưu, không được đảo:**

1. Tăng số partition (over-provision, làm một lần từ đầu)
2. Tăng `KAFKA_CONCURRENCY` (rẻ nhất — chỉ tốn thêm chút RAM)
3. Thêm process bằng PM2 autoscaler
4. Chuyển sang KEDA khi có k8s (scale-to-zero, thứ PM2 không làm được)

**Graceful shutdown là bắt buộc** ở mọi mức. Thiếu nó thì mỗi lần scale down đều gây
rebalance dài và xử lý lại một loạt message:

```ts
app.enableShutdownHooks();   // Nest sẽ gọi onApplicationShutdown khi nhận SIGTERM
```

PM2 phải để `kill_timeout` lớn hơn thời gian xử lý một batch, nếu không SIGKILL sẽ cắt ngang.
