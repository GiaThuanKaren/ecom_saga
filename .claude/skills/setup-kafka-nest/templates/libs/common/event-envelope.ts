/**
 * Envelope chuẩn cho MỌI event trong hệ thống.
 *
 * Vì sao cần envelope thay vì bắn thẳng payload:
 *  - `eventId`   -> khoá idempotency ở phía consumer (Kafka là at-least-once, message SẼ lặp)
 *  - `eventType` -> một topic có thể chở nhiều loại event, consumer route theo field này
 *  - `version`   -> tiến hoá schema mà không phá consumer cũ
 *  - `correlationId` -> nối toàn bộ event của một saga lại với nhau khi debug
 *  - `causationId`   -> event này sinh ra bởi event nào; dựng lại được cây nhân quả
 *  - `occurredAt`    -> tính TIME LAG (thứ business quan tâm), khác với offset lag
 */
export interface EventEnvelope<T = unknown> {
  eventId: string;
  eventType: string;
  version: number;
  occurredAt: string; // ISO-8601
  correlationId: string;
  causationId?: string;
  producer: string; // tên service phát event
  payload: T;
}

/** Header Kafka — dùng cho routing và trace mà không phải parse body. */
export const EVENT_HEADERS = {
  EVENT_ID: 'x-event-id',
  EVENT_TYPE: 'x-event-type',
  VERSION: 'x-event-version',
  CORRELATION_ID: 'x-correlation-id',
  CAUSATION_ID: 'x-causation-id',
  PRODUCER: 'x-producer',
  RETRY_COUNT: 'x-retry-count',
  ORIGINAL_TOPIC: 'x-original-topic',
  ERROR: 'x-error',
  TRACEPARENT: 'traceparent', // W3C trace context, để nối span xuyên Kafka
} as const;

export function buildEnvelope<T>(args: {
  eventType: string;
  payload: T;
  producer: string;
  correlationId: string;
  causationId?: string;
  version?: number;
}): EventEnvelope<T> {
  return {
    eventId: crypto.randomUUID(),
    eventType: args.eventType,
    version: args.version ?? 1,
    occurredAt: new Date().toISOString(),
    correlationId: args.correlationId,
    causationId: args.causationId,
    producer: args.producer,
    payload: args.payload,
  };
}
