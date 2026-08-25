import { registerAs } from '@nestjs/config';
import { KafkaConfig, logLevel } from 'kafkajs';

/**
 * Cấu hình Kafka tập trung. Mỗi tham số đều có ảnh hưởng trực tiếp đến
 * độ trễ / khả năng scale — đọc comment trước khi chỉnh.
 */
export default registerAs('kafka', () => ({
  clientId: process.env.KAFKA_CLIENT_ID ?? 'ecom-saga',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),

  /**
   * Số partition được xử lý SONG SONG trong MỘT process.
   * - ELU thấp (<0.3) mà lag cao  -> tăng số này, rẻ hơn nhiều so với thêm process
   * - ELU cao (>0.9)              -> tăng vô ích, phải thêm process
   * Tổng concurrency toàn hệ = (số worker) x (số này), và phải <= số partition.
   */
  concurrency: Number(process.env.KAFKA_CONCURRENCY ?? 4),

  /**
   * Broker coi consumer là chết nếu không nhận heartbeat trong khoảng này
   * -> kích hoạt rebalance. Quá ngắn = rebalance oan khi GC pause.
   */
  sessionTimeout: Number(process.env.KAFKA_SESSION_TIMEOUT_MS ?? 30_000),
  heartbeatInterval: Number(process.env.KAFKA_HEARTBEAT_INTERVAL_MS ?? 3_000),

  /**
   * Trần thời gian xử lý một batch. Vượt = bị đá khỏi group giữa chừng,
   * message chưa commit sẽ chạy lại ở worker khác.
   * Nếu hay bị: giảm maxBytes/batch size thay vì tăng bừa con số này.
   */
  maxPollInterval: Number(process.env.KAFKA_MAX_POLL_INTERVAL_MS ?? 300_000),

  maxRetries: Number(process.env.KAFKA_RETRY_MAX_ATTEMPTS ?? 3),
  ssl: process.env.KAFKA_SSL === 'true',
}));

export function buildKafkaClientConfig(cfg: {
  clientId: string;
  brokers: string[];
  ssl: boolean;
}): KafkaConfig {
  return {
    clientId: cfg.clientId,
    brokers: cfg.brokers,
    ssl: cfg.ssl,
    logLevel: process.env.NODE_ENV === 'production' ? logLevel.WARN : logLevel.INFO,
    retry: {
      initialRetryTime: 300,
      retries: 8, // retry ở tầng kết nối, khác với retry business logic
    },
  };
}
