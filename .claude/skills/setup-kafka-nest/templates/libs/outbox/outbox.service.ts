import { Injectable } from '@nestjs/common';
import { buildEnvelope, EventEnvelope } from '@lib/common';

/**
 * Cách DUY NHẤT được phép phát event từ business logic.
 *
 * Dùng đúng — event và dữ liệu cùng sống cùng chết:
 *
 *   await this.prisma.$transaction(async (tx) => {
 *     const order = await tx.order.create({ data: {...} });
 *     await this.outbox.emit(tx, {
 *       topic: 'order.created',
 *       eventType: 'OrderCreated',
 *       partitionKey: order.id,        // cùng đơn => cùng partition => đúng thứ tự
 *       aggregateType: 'Order',
 *       aggregateId: order.id,
 *       correlationId: ctx.correlationId,
 *       payload: { orderId: order.id, total: order.total },
 *     });
 *   });
 *
 * Dùng sai (dual-write, sẽ mất event khi crash):
 *
 *   await this.prisma.order.create(...);
 *   await this.producer.publish(...);   // ❌ không cùng transaction
 */
@Injectable()
export class OutboxService {
  constructor(private readonly producerName: string) {}

  /**
   * @param tx Prisma transaction client. BẮT BUỘC truyền `tx`, không phải `prisma`.
   *           Truyền nhầm sẽ ghi ngoài transaction và mất hết ý nghĩa của outbox.
   */
  async emit(
    tx: any,
    args: {
      topic: string;
      eventType: string;
      partitionKey: string;
      aggregateType: string;
      aggregateId: string;
      correlationId: string;
      causationId?: string;
      payload: Record<string, unknown>;
      version?: number;
    },
  ): Promise<EventEnvelope> {
    const envelope = buildEnvelope({
      eventType: args.eventType,
      payload: args.payload,
      producer: this.producerName,
      correlationId: args.correlationId,
      causationId: args.causationId,
      version: args.version,
    });

    await tx.outboxEvent.create({
      data: {
        eventId: envelope.eventId,
        eventType: args.eventType,
        topic: args.topic,
        partitionKey: args.partitionKey,
        payload: envelope as unknown as object,
        version: envelope.version,
        aggregateType: args.aggregateType,
        aggregateId: args.aggregateId,
        correlationId: args.correlationId,
        causationId: args.causationId,
      },
    });

    return envelope;
  }
}
