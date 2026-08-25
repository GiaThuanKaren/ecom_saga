import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Admin, Kafka } from 'kafkajs';
import { buildKafkaClientConfig } from './kafka.config';

export interface PartitionLag {
  partition: number;
  committed: number;
  latest: number;
  lag: number;
}

/**
 * Đọc consumer lag từ code — dùng cho health check, endpoint /metrics,
 * và cho autoscaler quyết định số worker.
 */
@Injectable()
export class KafkaAdminService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaAdminService.name);
  private admin!: Admin;

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    const kafka = new Kafka(
      buildKafkaClientConfig({
        clientId: `${this.config.getOrThrow('kafka.clientId')}-admin`,
        brokers: this.config.getOrThrow('kafka.brokers'),
        ssl: this.config.get('kafka.ssl') ?? false,
      }),
    );
    this.admin = kafka.admin();
    await this.admin.connect();
  }

  async onModuleDestroy() {
    await this.admin?.disconnect();
  }

  /**
   * Lag THEO TỪNG PARTITION — luôn nhìn ở mức này, đừng chỉ nhìn tổng.
   * Tổng 60k chia đều 12 partition = thiếu công suất thật.
   * Tổng 60k dồn vào 1 partition = hot key, thêm worker không cứu được.
   */
  async getLag(groupId: string, topic: string): Promise<PartitionLag[]> {
    const [latest, committed] = await Promise.all([
      this.admin.fetchTopicOffsets(topic),
      this.admin.fetchOffsets({ groupId, topics: [topic] }),
    ]);

    const committedMap = new Map(
      committed[0].partitions.map((p) => [p.partition, Number(p.offset)]),
    );

    return latest.map((p) => {
      const c = committedMap.get(p.partition) ?? 0;
      // offset -1 nghĩa là group chưa từng commit partition này
      const committedOffset = c < 0 ? 0 : c;
      return {
        partition: p.partition,
        committed: committedOffset,
        latest: Number(p.offset),
        lag: Math.max(0, Number(p.offset) - committedOffset),
      };
    });
  }

  async getTotalLag(groupId: string, topic: string): Promise<number> {
    const parts = await this.getLag(groupId, topic);
    return parts.reduce((sum, p) => sum + p.lag, 0);
  }

  /**
   * Độ lệch lag giữa các partition. > 0.5 là dấu hiệu hot key rõ ràng.
   * Công thức: (max - trungbinh) / max
   */
  async getLagSkew(groupId: string, topic: string): Promise<number> {
    const parts = await this.getLag(groupId, topic);
    const lags = parts.map((p) => p.lag);
    const max = Math.max(...lags);
    if (max === 0) return 0;
    const avg = lags.reduce((a, b) => a + b, 0) / lags.length;
    return (max - avg) / max;
  }

  async ensureTopic(topic: string, numPartitions: number): Promise<void> {
    const existing = await this.admin.listTopics();
    if (existing.includes(topic)) return;
    await this.admin.createTopics({
      topics: [{ topic, numPartitions, replicationFactor: 1 }],
      waitForLeaders: true,
    });
    this.logger.log(`Đã tạo topic ${topic} (${numPartitions} partition)`);
  }
}
