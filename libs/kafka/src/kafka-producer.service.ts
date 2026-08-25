import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Partitioners, Producer } from 'kafkajs';
import { buildKafkaClientConfig } from './kafka.config';
import { EVENT_HEADERS, EventEnvelope } from '@lib/common';

/**
 * Producer dùng chung.
 *
 * CẢNH BÁO: business logic KHÔNG được gọi trực tiếp service này.
 * Luôn đi qua OutboxService để tránh dual-write (ghi DB thành công nhưng
 * publish thất bại, hoặc ngược lại). Chỉ OutboxPublisher mới gọi `publish`.
 */
@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaProducerService.name);
  private producer!: Producer;

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    const kafka = new Kafka(
      buildKafkaClientConfig({
        clientId: this.config.getOrThrow('kafka.clientId'),
        brokers: this.config.getOrThrow('kafka.brokers'),
        ssl: this.config.get('kafka.ssl') ?? false,
      }),
    );

    this.producer = kafka.producer({
      // Partitioner mặc định của KafkaJS v2 tương thích với Java client —
      // cùng key sẽ vào cùng partition ở mọi ngôn ngữ.
      createPartitioner: Partitioners.DefaultPartitioner,
      // idempotent=true: broker khử trùng lặp khi producer retry.
      // Kéo theo acks=all, maxInFlightRequests<=5, retries=Infinity.
      idempotent: true,
      allowAutoTopicCreation: false, // topic phải khai báo tường minh
    });

    await this.producer.connect();
    this.logger.log('Kafka producer đã kết nối');
  }

  async onModuleDestroy() {
    await this.producer?.disconnect();
  }

  /**
   * @param key Partition key. Quyết định THỨ TỰ: cùng key => cùng partition => xử lý tuần tự.
   *            Dùng `orderId` cho event của đơn hàng. Đừng dùng key có phân bố lệch
   *            (ví dụ merchantId khi có 1 merchant chiếm 80% traffic) — sẽ tạo hot partition.
   */
  async publish<T>(topic: string, key: string, event: EventEnvelope<T>): Promise<void> {
    await this.producer.send({
      topic,
      messages: [
        {
          key,
          value: JSON.stringify(event),
          headers: {
            [EVENT_HEADERS.EVENT_ID]: event.eventId,
            [EVENT_HEADERS.EVENT_TYPE]: event.eventType,
            [EVENT_HEADERS.VERSION]: String(event.version),
            [EVENT_HEADERS.CORRELATION_ID]: event.correlationId,
            [EVENT_HEADERS.PRODUCER]: event.producer,
            ...(event.causationId
              ? { [EVENT_HEADERS.CAUSATION_ID]: event.causationId }
              : {}),
          },
          timestamp: String(new Date(event.occurredAt).getTime()),
        },
      ],
    });
  }

  /** Gửi cả batch — throughput cao hơn nhiều so với gọi publish trong vòng lặp. */
  async publishBatch(
    items: Array<{ topic: string; key: string; event: EventEnvelope }>,
  ): Promise<void> {
    const byTopic = new Map<string, typeof items>();
    for (const item of items) {
      const list = byTopic.get(item.topic) ?? [];
      list.push(item);
      byTopic.set(item.topic, list);
    }

    await this.producer.sendBatch({
      topicMessages: [...byTopic.entries()].map(([topic, list]) => ({
        topic,
        messages: list.map(({ key, event }) => ({
          key,
          value: JSON.stringify(event),
          headers: {
            [EVENT_HEADERS.EVENT_ID]: event.eventId,
            [EVENT_HEADERS.EVENT_TYPE]: event.eventType,
            [EVENT_HEADERS.CORRELATION_ID]: event.correlationId,
          },
        })),
      })),
    });
  }
}
