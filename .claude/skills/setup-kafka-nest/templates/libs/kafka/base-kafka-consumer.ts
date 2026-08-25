import {
  Injectable,
  Logger,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer, EachBatchPayload, Kafka, KafkaMessage } from 'kafkajs';
import { buildKafkaClientConfig } from './kafka.config';
import { EVENT_HEADERS, EventEnvelope } from '@lib/common';

export interface ConsumerOptions {
  groupId: string;
  topics: string[];
  /** Số partition xử lý song song trong process này. Xem kafka.config.ts. */
  concurrency?: number;
  /** Số lần retry qua retry-topic trước khi đẩy vào DLQ. */
  maxRetries?: number;
  fromBeginning?: boolean;
}

/**
 * Lớp cha cho mọi consumer. Đã xử lý sẵn những thứ hay làm sai:
 *
 *  1. MANUAL RESOLVE OFFSET  — chỉ commit offset của message đã xử lý xong thật sự.
 *     `eachBatchAutoResolve: false` là điểm mấu chốt; để mặc định thì KafkaJS commit
 *     cả batch kể cả khi crash giữa chừng => mất message.
 *  2. HEARTBEAT TRONG VÒNG LẶP — batch lớn + xử lý chậm sẽ vượt sessionTimeout và
 *     bị đá khỏi group. Gọi heartbeat() sau mỗi message.
 *  3. RETRY KHÔNG CHẶN — message lỗi được đẩy sang topic .retry rồi resolve luôn,
 *     không giữ partition. Nếu retry tại chỗ, một message độc sẽ chặn cả partition.
 *  4. DLQ — hết lượt retry thì sang .dlq kèm header lỗi, KHÔNG bao giờ drop im lặng.
 *  5. GRACEFUL SHUTDOWN — disconnect() để commit offset và rời group tử tế; thiếu
 *     bước này thì mỗi lần scale down sẽ gây rebalance dài và xử lý lại nhiều message.
 *  6. isRunning/isStale — dừng ngay khi partition đã bị gán cho worker khác, tránh
 *     làm việc thừa sau rebalance.
 */
@Injectable()
export abstract class BaseKafkaConsumer implements OnModuleInit, OnApplicationShutdown {
  protected readonly logger = new Logger(this.constructor.name);
  private consumer!: Consumer;
  private kafka!: Kafka;

  protected constructor(
    private readonly opts: ConsumerOptions,
    private readonly clientCfg: { clientId: string; brokers: string[]; ssl: boolean },
    private readonly producerSend: (
      topic: string,
      key: string,
      value: Buffer,
      headers: Record<string, string>,
    ) => Promise<void>,
  ) {}

  /** Cài đặt tại consumer con. Ném lỗi = message sẽ đi vào luồng retry/DLQ. */
  protected abstract handle(
    event: EventEnvelope,
    ctx: { topic: string; partition: number; key: string | null; offset: string },
  ): Promise<void>;

  async onModuleInit() {
    this.kafka = new Kafka(buildKafkaClientConfig(this.clientCfg));
    this.consumer = this.kafka.consumer({
      groupId: this.opts.groupId,
      sessionTimeout: 30_000,
      heartbeatInterval: 3_000,
      // Rebalance là stop-the-world: cả group dừng vài giây mỗi lần thêm/bớt worker.
      // Nếu autoscale thường xuyên, cân nhắc @confluentinc/kafka-javascript để dùng
      // cooperative-sticky assignor (chỉ partition bị chuyển mới dừng).
      maxBytesPerPartition: 1_048_576, // 1MB, giảm nếu hay vượt maxPollInterval
    });

    await this.consumer.connect();
    for (const topic of this.opts.topics) {
      await this.consumer.subscribe({
        topic,
        fromBeginning: this.opts.fromBeginning ?? false,
      });
    }

    this.registerInstrumentation();

    await this.consumer.run({
      partitionsConsumedConcurrently: this.opts.concurrency ?? 4,
      // Tự quyết định offset nào được coi là "xong" — xem lý do (1) ở trên
      eachBatchAutoResolve: false,
      autoCommit: true,
      autoCommitInterval: 5_000,
      autoCommitThreshold: 100,
      eachBatch: (payload) => this.processBatch(payload),
    });

    this.logger.log(
      `Đang consume [${this.opts.topics.join(', ')}] group=${this.opts.groupId} concurrency=${this.opts.concurrency ?? 4}`,
    );
  }

  private async processBatch({
    batch,
    resolveOffset,
    heartbeat,
    isRunning,
    isStale,
  }: EachBatchPayload) {
    for (const message of batch.messages) {
      // Rebalance đã xảy ra hoặc app đang shutdown -> dừng, không commit thêm
      if (!isRunning() || isStale()) break;

      const started = Date.now();
      try {
        const event = JSON.parse(message.value!.toString()) as EventEnvelope;
        await this.handle(event, {
          topic: batch.topic,
          partition: batch.partition,
          key: message.key?.toString() ?? null,
          offset: message.offset,
        });

        this.onSuccess(batch.topic, batch.partition, Date.now() - started, event);
      } catch (err) {
        await this.routeFailure(batch.topic, message, err as Error);
      }

      // Đánh dấu xong SAU khi đã xử lý (hoặc đã đẩy sang retry/DLQ thành công)
      resolveOffset(message.offset);
      // Giữ nhịp heartbeat, tránh bị coi là chết khi batch dài
      await heartbeat();
    }
  }

  /**
   * Message lỗi đi đâu: `<topic>.retry` nếu còn lượt, `<topic>.dlq` nếu hết.
   * Consumer của topic .retry nên tự delay (setTimeout + consumer.pause) theo
   * exponential backoff trước khi xử lý lại.
   */
  private async routeFailure(topic: string, message: KafkaMessage, err: Error) {
    const headers = message.headers ?? {};
    const retryCount = Number(headers[EVENT_HEADERS.RETRY_COUNT]?.toString() ?? '0');
    const max = this.opts.maxRetries ?? 3;
    const baseTopic = topic.replace(/\.(retry|dlq)$/, '');
    const isDlq = retryCount >= max;
    const target = isDlq ? `${baseTopic}.dlq` : `${baseTopic}.retry`;

    this.logger.warn(
      `${isDlq ? 'DLQ' : `Retry ${retryCount + 1}/${max}`} ${topic} offset=${message.offset}: ${err.message}`,
    );

    await this.producerSend(target, message.key?.toString() ?? '', message.value!, {
      ...Object.fromEntries(
        Object.entries(headers).map(([k, v]) => [k, v?.toString() ?? '']),
      ),
      [EVENT_HEADERS.RETRY_COUNT]: String(retryCount + 1),
      [EVENT_HEADERS.ORIGINAL_TOPIC]: baseTopic,
      [EVENT_HEADERS.ERROR]: err.message.slice(0, 500),
    });

    this.onFailure(topic, err, isDlq);
  }

  /** Ghi đè ở lớp con hoặc nối vào MetricsService để xuất Prometheus. */
  protected onSuccess(
    _topic: string,
    _partition: number,
    _durationMs: number,
    _event: EventEnvelope,
  ): void {}
  protected onFailure(_topic: string, _err: Error, _toDlq: boolean): void {}

  /**
   * Nguồn metric quan trọng nhất của consumer.
   * END_BATCH_PROCESS cho: duration, batchSize, offsetLag theo từng partition.
   * GROUP_JOIN cho: thời gian rebalance — theo dõi để phát hiện autoscale flapping.
   */
  private registerInstrumentation() {
    this.consumer.on(this.consumer.events.END_BATCH_PROCESS, (e) => {
      const { topic, partition, duration, batchSize, offsetLag } = e.payload;
      this.onBatchMetrics({
        topic,
        partition,
        msPerMessage: batchSize > 0 ? duration / batchSize : 0,
        offsetLag: Number(offsetLag),
      });
    });

    this.consumer.on(this.consumer.events.GROUP_JOIN, (e) => {
      this.logger.log(
        `Rebalance xong sau ${e.payload.duration}ms, group=${e.payload.groupId}`,
      );
    });

    this.consumer.on(this.consumer.events.CRASH, (e) => {
      this.logger.error(
        `Consumer crash: ${e.payload.error?.message} (restart=${e.payload.restart})`,
      );
    });
  }

  protected onBatchMetrics(_m: {
    topic: string;
    partition: number;
    msPerMessage: number;
    offsetLag: number;
  }): void {}

  /**
   * Nest gọi hook này khi nhận SIGTERM (cần app.enableShutdownHooks()).
   * PM2 phải để kill_timeout >= thời gian xử lý một batch, nếu không sẽ bị SIGKILL giữa chừng.
   */
  async onApplicationShutdown(signal?: string) {
    this.logger.log(`Nhận ${signal}, đang rời consumer group...`);
    await this.consumer?.disconnect();
    this.logger.log('Đã disconnect sạch');
  }
}
