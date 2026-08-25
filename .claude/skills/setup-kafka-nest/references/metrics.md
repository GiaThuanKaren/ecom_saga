# Metrics playbook

Bốn nhóm số liệu. Nhóm 1 nói *có vấn đề không*, nhóm 2–3 nói *vấn đề ở đâu*,
nhóm 4 nói *scale bao nhiêu là đủ*.

## Nhóm 1 — Có đang tụt hậu không

| Metric | Ý nghĩa | Nguồn |
|---|---|---|
| **Offset lag** | Còn bao nhiêu message chưa xử lý | `kafka_consumer_lag{topic,partition,group}` |
| **Time lag** | Message đang trễ bao nhiêu **giây** | `kafka_consumer_time_lag_seconds` |

Offset lag 100k nghe đáng sợ, nhưng nếu throughput 50k/s thì chỉ trễ 2 giây.
Ngược lại lag 500 trên topic 1 msg/s là trễ 8 phút.

> **Đặt SLO theo time lag. Dùng offset lag để autoscale.**

Đo nhanh không cần setup gì:

```bash
bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh lag order-workers
```

**Luôn nhìn lag theo từng partition, đừng nhìn tổng.** Xem bảng chẩn đoán bên dưới.

## Nhóm 2 — Chậm ở đâu

Chặng đường của một message:

```
produce → [chờ trong topic] → fetch → [chờ trong queue nội bộ] → handler → commit
              ↑ offset lag              ↑ concurrency thấp        ↑ code chậm
```

| Metric | Prometheus | Đọc thế nào |
|---|---|---|
| Thời gian xử lý message | `kafka_message_process_duration_ms` | Nhìn **p95/p99**, không nhìn trung bình |
| Thời gian gọi dependency | `dependency_duration_ms{dependency,operation}` | 90% thời gian thường nằm ở đây |
| Thời gian rebalance | `kafka_rebalance_duration_ms` | Tăng đột biến = autoscale flapping |
| Tỉ lệ vào DLQ | `rate(kafka_messages_total{status="dlq"}[5m])` | Tăng dần = dependency đang lỗi |
| Outbox tồn đọng | `outbox_pending_events` | Tăng = Kafka hoặc publisher có vấn đề |

Trung bình 40ms nhưng p99 3000ms nghĩa là cứ 100 message có 1 con nghẽn cả partition —
vì trong một partition, message được xử lý tuần tự.

## Nhóm 3 — Worker đã đầy chưa

CPU 40% **không** có nghĩa là còn chỗ trống. Chỉ số đúng là Event Loop Utilization:

| Metric | Ngưỡng | Kết luận |
|---|---|---|
| `nodejs_event_loop_utilization` | > 0.9 | CPU-bound → thêm **process**, tăng concurrency vô ích |
| `nodejs_event_loop_utilization` | < 0.3 mà lag cao | Chờ I/O → tăng `partitionsConsumedConcurrently`, thêm process là lãng phí |
| `nodejs_event_loop_delay_p99_ms` | > 100ms | Có tác vụ đồng bộ nặng chặn cả process, kể cả heartbeat Kafka |
| `nodejs_heap_size_used_bytes` | tăng đều, không giảm sau GC | Leak — thường do buffer message tích tụ khi consume nhanh hơn xử lý |

## Nhóm 4 — Cần bao nhiêu worker (Little's Law)

```
concurrency cần thiết = arrival_rate (msg/s) × processing_time (s)
```

Ví dụ: 1.000 msg/s, mỗi message 50ms → `1000 × 0.05 = 50` slot song song.

| Nếu chọn | Số worker | Partition tối thiểu |
|---|---|---|
| `KAFKA_CONCURRENCY=1` | 50 | 50 |
| `KAFKA_CONCURRENCY=4` | 13 | 52 |
| `KAFKA_CONCURRENCY=10` | 5 | 50 |

Nhân hệ số an toàn 1.3–1.5 cho burst. **Partition phải ≥ tổng concurrency**, nếu không
slot sẽ nằm không.

Đảo ngược công thức để tìm nghẽn: có 50 slot mà chỉ đạt 400 msg/s thay vì 1000 nghĩa là
`processing_time` thực tế đang là 125ms chứ không phải 50ms → quay lại nhóm 2.

## Bảng chẩn đoán

| Triệu chứng | Nguyên nhân thường gặp | Hành động |
|---|---|---|
| Lag tăng tuyến tính, đều mọi partition | Thiếu công suất thật | Scale theo Little's Law |
| Lag dồn 1–2 partition | **Hot key** | Đổi partition key hoặc tách topic riêng cho tenant lớn. Thêm worker KHÔNG cứu được |
| Lag tăng rồi tự về 0 theo chu kỳ | Burst traffic | Không cần scale, chỉ cần time lag < SLO |
| ELU thấp + lag cao | Chờ I/O | Tăng `KAFKA_CONCURRENCY`, batch DB write |
| ELU ~1.0 | CPU-bound | Thêm process, hoặc đẩy phần nặng sang `worker_threads` |
| Rebalance rate cao | Vượt `maxPollInterval`, hoặc autoscale flapping | Tăng cooldown, giảm `maxBytesPerPartition`, dùng static membership |
| p99 >> p50 | Vài message độc | Timeout cho handler + đẩy sang retry topic |
| Lag = 0 nhưng dữ liệu thiếu | Commit trước khi xử lý xong | `eachBatchAutoResolve: false` + resolve sau khi xử lý |
| DLQ rate tăng dần | Dependency đang lỗi | Circuit breaker, đừng retry vô hạn |
| `outbox_pending_events` tăng | Publisher chết hoặc Kafka down | Kiểm tra `lastError` trong bảng outbox |

## Truy vấn PromQL hay dùng

```promql
# Tổng lag theo consumer group
sum by (group) (kafka_consumer_lag)

# Độ lệch lag giữa các partition — > 0.5 là hot key
(max by (topic) (kafka_consumer_lag) - avg by (topic) (kafka_consumer_lag))
  / max by (topic) (kafka_consumer_lag)

# Throughput thực tế (msg/s)
sum by (topic) (rate(kafka_messages_total{status="ok"}[5m]))

# p99 thời gian xử lý
histogram_quantile(0.99, sum by (le, topic) (rate(kafka_message_process_duration_ms_bucket[5m])))

# Time lag p99 — số để đối chiếu SLO
histogram_quantile(0.99, sum by (le, topic) (rate(kafka_consumer_time_lag_seconds_bucket[5m])))

# Tỉ lệ lỗi vào DLQ
sum(rate(kafka_messages_total{status="dlq"}[5m]))
  / sum(rate(kafka_messages_total[5m]))

# Dự báo: bao lâu nữa lag về 0 (giây). Âm = đang tụt hậu, không bao giờ đuổi kịp
sum(kafka_consumer_lag) / sum(rate(kafka_messages_total{status="ok"}[5m]))
```

## Thứ tự tối ưu

Sai thứ tự sẽ tối ưu nhầm chỗ:

1. **Đo baseline trước khi sửa bất cứ thứ gì.** Không có số trước thì không biết có cải thiện không.
2. **Đặt SLO** — ví dụ "time lag p99 < 30s". Không có ngưỡng thì tối ưu vô tận.
3. **Tìm nghẽn bằng latency breakdown**, đừng đoán. Thường không phải Kafka, mà là một
   query N+1 hoặc HTTP call không có connection pool.
4. **Sửa code trước, scale sau.** Giảm processing_time từ 50ms xuống 10ms = giảm 5 lần
   số worker. Rẻ hơn nhiều so với chạy 5 lần số máy.
5. **Đo lại**, xác nhận, rồi mới chỉnh ngưỡng autoscale theo số thật.
