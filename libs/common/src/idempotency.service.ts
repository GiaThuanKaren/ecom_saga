import { Injectable, Logger } from '@nestjs/common';

/**
 * Chống xử lý trùng event.
 *
 * BẮT BUỘC với mọi consumer. Lý do: Kafka bảo đảm at-least-once, nên message sẽ
 * bị giao lại khi rebalance, khi consumer chết trước lúc commit, khi retry.
 * Không có lớp này thì autoscale = sinh dữ liệu trùng.
 *
 * Điểm mấu chốt: `markProcessed` phải nằm TRONG CÙNG transaction với business
 * logic. Nếu tách ra, crash giữa hai lệnh sẽ khiến event bị xử lý hai lần
 * (đánh dấu trước) hoặc mất dấu (đánh dấu sau).
 */
export interface IdempotencyStore {
  $transaction<R>(fn: (tx: any) => Promise<R>): Promise<R>;
}

@Injectable()
export class IdempotencyService {
  private readonly logger = new Logger(IdempotencyService.name);

  /**
   * Chạy `work` đúng một lần cho mỗi (consumerGroup, eventId).
   * Trả về true nếu đã thực thi, false nếu bỏ qua vì trùng.
   */
  async once(
    prisma: IdempotencyStore,
    args: { eventId: string; consumerGroup: string; eventType: string },
    work: (tx: any) => Promise<void>,
  ): Promise<boolean> {
    try {
      await prisma.$transaction(async (tx) => {
        // Unique constraint (eventId, consumerGroup) sẽ ném lỗi P2002 nếu trùng.
        // Đặt lệnh này TRƯỚC work: nếu trùng thì rollback ngay, chưa đụng dữ liệu.
        await tx.processedEvent.create({
          data: {
            eventId: args.eventId,
            consumerGroup: args.consumerGroup,
            eventType: args.eventType,
          },
        });
        await work(tx);
      });
      return true;
    } catch (err: any) {
      if (err?.code === 'P2002') {
        this.logger.debug(
          `Bỏ qua event trùng: ${args.eventType} ${args.eventId} (${args.consumerGroup})`,
        );
        return false;
      }
      throw err;
    }
  }
}
