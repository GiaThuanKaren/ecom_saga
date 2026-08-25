# Event catalog

**Quy tắc: khai báo event ở đây TRƯỚC khi viết code.** Event là hợp đồng công khai giữa
các service — sửa sau khi đã có consumer là phá vỡ hợp đồng.

## Quy ước đặt tên

| Thành phần | Quy ước | Ví dụ |
|---|---|---|
| Topic | `<aggregate>.<hành-động-quá-khứ>`, kebab-case | `order.created`, `inventory.reserve-requested` |
| eventType | PascalCase | `OrderCreated`, `InventoryReserveRequested` |
| Consumer group | `<service>-<mục-đích>` | `inventory-order-listener` |
| Retry / DLQ | `<topic>.retry` / `<topic>.dlq` | `order.created.retry` |

Event luôn ở **thì quá khứ** — nó mô tả việc đã xảy ra, không phải mệnh lệnh. Ngoại lệ
duy nhất là command-style topic (`*.requested`), dùng khi một service yêu cầu service khác làm gì đó.

## Envelope

Mọi message đều là `EventEnvelope` (xem `templates/libs/common/event-envelope.ts`):

```json
{
  "eventId": "9f3c...",
  "eventType": "OrderCreated",
  "version": 1,
  "occurredAt": "2026-08-24T10:15:30.000Z",
  "correlationId": "saga-7a21...",
  "causationId": "event-gây-ra-event-này",
  "producer": "order-service",
  "payload": { }
}
```

Kèm header Kafka: `x-event-id`, `x-event-type`, `x-correlation-id`, `x-retry-count`,
`traceparent`. Header cho phép route và trace mà không cần parse body.

## Danh mục

### order.created — 12 partition

- **Key:** `orderId` — giữ thứ tự mọi event của cùng một đơn
- **Producer:** order-service
- **Consumer:** `payment-orchestrator`, `notification-order-listener`, `analytics-ingest`

```ts
payload: {
  orderId: string;
  customerId: string;
  items: Array<{ productId: string; qty: number; unitPrice: number }>;
  totalAmount: number;
  currency: 'VND';
}
```

### payment.requested — 12 partition

- **Key:** `orderId`
- **Producer:** order-service (saga orchestrator)
- **Consumer:** `payment-processor`

```ts
payload: { orderId: string; paymentId: string; amount: number; method: 'card' | 'wallet' | 'cod' }
```

### payment.succeeded / payment.failed — 12 partition

- **Key:** `orderId`
- **Producer:** payment-service
- **Consumer:** `order-saga`, `notification-order-listener`, `analytics-ingest`

```ts
// succeeded
payload: { orderId: string; paymentId: string; amount: number; transactionRef: string }
// failed
payload: { orderId: string; paymentId: string; reason: string; retriable: boolean }
```

### inventory.reserve-requested — 12 partition

- **Key:** `orderId`
- **Consumer:** `inventory-reserver`

```ts
payload: { orderId: string; items: Array<{ productId: string; qty: number }> }
```

### inventory.reserved / inventory.reservation-failed / inventory.released — 12 partition

- **Key:** `orderId`
- **Producer:** inventory-service

```ts
// reserved
payload: { orderId: string; reservationId: string; items: [...] }
// reservation-failed
payload: { orderId: string; unavailable: Array<{ productId: string; requested: number; available: number }> }
// released  (event bù trừ của saga)
payload: { orderId: string; reservationId: string; reason: string }
```

### order.confirmed / order.cancelled — 12 partition

- **Key:** `orderId`
- **Producer:** order-service

```ts
payload: { orderId: string; confirmedAt?: string; cancelledAt?: string; reason?: string }
```

### notification.requested — 6 partition

- **Key:** `customerId` — không cần thứ tự nghiêm ngặt, chỉ cần không gửi trùng
- **Consumer:** `notification-sender`

```ts
payload: { customerId: string; channel: 'email' | 'sms' | 'push'; template: string; data: Record<string, unknown> }
```

---

## Chọn partition key

Đây là quyết định khó đảo ngược nhất trong toàn hệ thống.

| Key | Được gì | Mất gì |
|---|---|---|
| `orderId` | Thứ tự đúng trong từng đơn; phân bố đều | Không giữ được thứ tự giữa các đơn của cùng khách |
| `customerId` | Thứ tự theo khách | Khách VIP đặt nhiều → hot partition |
| `merchantId` | Thứ tự theo shop | **Rất dễ lệch** — 1 shop lớn có thể chiếm 80% traffic |
| `null` (round-robin) | Phân bố hoàn hảo | **Mất hoàn toàn thứ tự** |

Dự án này dùng `orderId` cho toàn bộ domain event. Lý do: mọi bất biến nghiệp vụ đều
nằm trong phạm vi một đơn hàng, nên chỉ cần thứ tự ở phạm vi đó.

Phát hiện hot partition: `04-infra.sh lag <group>` rồi so cột LAG giữa các partition.
Hoặc metric `kafka_consumer_lag` nhóm theo label `partition` trong Grafana.

## Chọn số partition

```
partition >= tổng concurrency dự kiến = (số worker tối đa) × (partitionsConsumedConcurrently)
```

12 partition với `concurrency: 4` cho phép scale tới 3 worker mà vẫn dùng hết partition,
hoặc 12 worker nếu hạ concurrency về 1. **Tăng partition được, giảm thì không** — nên
over-provision ngay từ đầu. Chi phí của partition thừa là vài file handle, rất rẻ.

## Tiến hoá schema

Tăng `version` khi thay đổi payload. Quy tắc tương thích:

- **Thêm field optional** → an toàn, consumer cũ bỏ qua
- **Xoá field / đổi kiểu / đổi tên** → phá vỡ hợp đồng. Phải chạy song song hai version
  và chỉ gỡ version cũ khi mọi consumer đã chuyển
- **Đổi ý nghĩa của field mà giữ nguyên tên** → nguy hiểm nhất, không có công cụ nào bắt được

Từ Giai đoạn 6, dùng Schema Registry với `BACKWARD` compatibility để CI tự chặn thay đổi phá vỡ.
