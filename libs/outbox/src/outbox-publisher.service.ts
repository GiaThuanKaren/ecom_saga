import { Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { KafkaProducerService } from '@lib/kafka';

/**
 * Đọc bảng outbox_events và publish lên Kafka.
 *
 * Chạy như một background loop trong chính service sở hữu outbox đó
 * (không tách process riêng ở giai đoạn học — thêm phức tạp mà không thêm hiểu biết).
 *
 * Ba điểm dễ sai:
 *  - Nhiều instance cùng poll một bảng => publish trùng. Dùng `FOR UPDATE SKIP LOCKED`
 *    để mỗi instance lấy một tập bản ghi khác nhau.
 *  - Publish rồi mới đánh dấu => crash ở giữa sẽ publish lại. Chấp nhận được vì
 *    consumer đã idempotent. Ngược lại (đánh dấu trước) thì MẤT event — không chấp nhận.
 *  - Poll interval quá dài làm tăng độ trễ end-to-end. 500ms là điểm cân bằng khi dev.
 *
 * Nâng cấp về sau: thay polling bằng CDC (Debezium đọc WAL của Postgres) —
 * độ trễ xuống mili-giây và không tạo tải poll lên DB.
 */
@Injectable()
export class OutboxPublisherService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger(OutboxPublisherService.name);
  private timer?: NodeJS.Timeout;
  private running = false;
  private stopping = false;

  constructor(
    private readonly prisma: any,
    private readonly producer: KafkaProducerService,
    private readonly config: ConfigService,
  ) {}

  onModuleInit() {
    const interval = Number(this.config.get('OUTBOX_POLL_INTERVAL_MS') ?? 500);
    this.timer = setInterval(() => void this.tick(), interval);
    this.logger.log(`Outbox publisher chạy mỗi ${interval}ms`);
  }

  async onApplicationShutdown() {
    this.stopping = true;
    if (this.timer) clearInterval(this.timer);
    // Đẩy nốt những gì còn tồn trước khi tắt
    while (this.running) await new Promise((r) => setTimeout(r, 50));
    await this.tick();
  }

  private async tick() {
    if (this.running || this.stopping) return; // không cho hai vòng chồng nhau
    this.running = true;

    try {
      const batchSize = Number(this.config.get('OUTBOX_BATCH_SIZE') ?? 100);

      await this.prisma.$transaction(async (tx: any) => {
        // SKIP LOCKED: instance khác đang giữ bản ghi nào thì bỏ qua bản ghi đó,
        // không chờ. Nhờ vậy nhiều instance chạy song song mà không publish trùng.
        const rows: any[] = await tx.$queryRawUnsafe(`
          SELECT id, topic, "partitionKey", payload
          FROM outbox_events
          WHERE "publishedAt" IS NULL
          ORDER BY "createdAt" ASC
          LIMIT ${batchSize}
          FOR UPDATE SKIP LOCKED
        `);

        if (rows.length === 0) return;

        for (const row of rows) {
          try {
            await this.producer.publish(row.topic, row.partitionKey, row.payload);
            await tx.outboxEvent.update({
              where: { id: row.id },
              data: { publishedAt: new Date() },
            });
          } catch (err: any) {
            await tx.outboxEvent.update({
              where: { id: row.id },
              data: {
                attempts: { increment: 1 },
                lastError: String(err?.message).slice(0, 500),
              },
            });
            // Ném ra để rollback cả batch: giữ nguyên THỨ TỰ event.
            // Publish tiếp các bản ghi sau sẽ làm consumer nhận event lệch thứ tự.
            throw err;
          }
        }

        this.logger.debug(`Đã publish ${rows.length} event từ outbox`);
      });
    } catch (err: any) {
      this.logger.error(`Outbox publish lỗi: ${err?.message}`);
    } finally {
      this.running = false;
    }
  }

  /** Số event tồn trong outbox — metric cảnh báo sớm, tăng nghĩa là Kafka đang có vấn đề. */
  async pendingCount(): Promise<number> {
    return this.prisma.outboxEvent.count({ where: { publishedAt: null } });
  }
}
