import { Injectable, OnModuleInit } from '@nestjs/common';
import { monitorEventLoopDelay, performance } from 'node:perf_hooks';
import {
  collectDefaultMetrics,
  Counter,
  Gauge,
  Histogram,
  Registry,
} from 'prom-client';

/**
 * Toàn bộ metric của một service. Xem references/metrics.md để biết
 * mỗi con số nói lên điều gì và ngưỡng nào cần hành động.
 */
@Injectable()
export class MetricsService implements OnModuleInit {
  readonly registry = new Registry();

  // --- Nhóm 1: có đang tụt hậu không -------------------------------------
  /** Lag theo TỪNG partition. Lệch nhiều giữa các partition = hot key. */
  readonly consumerLag = new Gauge({
    name: 'kafka_consumer_lag',
    help: 'Số message chưa xử lý, theo từng partition',
    labelNames: ['topic', 'partition', 'group'],
    registers: [this.registry],
  });

  /** Trễ bao nhiêu GIÂY — đây mới là thứ đặt SLO, không phải offset lag. */
  readonly consumerTimeLag = new Histogram({
    name: 'kafka_consumer_time_lag_seconds',
    help: 'now - event.occurredAt tại thời điểm xử lý xong',
    labelNames: ['topic', 'event_type'],
    buckets: [0.1, 0.5, 1, 5, 15, 30, 60, 300, 900],
    registers: [this.registry],
  });

  // --- Nhóm 2: chậm ở đâu -------------------------------------------------
  readonly processDuration = new Histogram({
    name: 'kafka_message_process_duration_ms',
    help: 'Thời gian xử lý một message',
    labelNames: ['topic', 'event_type', 'status'],
    // Buckets phủ từ vài ms tới vài giây — chỉnh theo p99 thực tế của bạn
    buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000],
    registers: [this.registry],
  });

  readonly dependencyDuration = new Histogram({
    name: 'dependency_duration_ms',
    help: 'Thời gian gọi dependency bên ngoài (db, http, redis)',
    labelNames: ['dependency', 'operation'],
    buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000],
    registers: [this.registry],
  });

  readonly rebalanceDuration = new Histogram({
    name: 'kafka_rebalance_duration_ms',
    help: 'Thời gian rebalance. Tăng đột biến = autoscale đang flapping',
    labelNames: ['group'],
    buckets: [100, 500, 1000, 5000, 15000, 30000, 60000],
    registers: [this.registry],
  });

  readonly messagesTotal = new Counter({
    name: 'kafka_messages_total',
    help: 'Số message đã xử lý',
    labelNames: ['topic', 'event_type', 'status'], // status: ok | retry | dlq
    registers: [this.registry],
  });

  // --- Nhóm 3: worker đã đầy chưa ----------------------------------------
  /**
   * Event Loop Utilization, 0..1. Chỉ số quyết định "thêm process hay thêm concurrency":
   *   > 0.9  => CPU-bound, phải thêm PROCESS
   *   < 0.3 mà lag cao => chờ I/O, chỉ cần tăng partitionsConsumedConcurrently
   */
  readonly eventLoopUtilization = new Gauge({
    name: 'nodejs_event_loop_utilization',
    help: 'Tỉ lệ event loop bận (0..1)',
    registers: [this.registry],
  });

  /** p99 > 100ms nghĩa là có tác vụ đồng bộ nặng chặn cả process, kể cả heartbeat Kafka. */
  readonly eventLoopDelayP99 = new Gauge({
    name: 'nodejs_event_loop_delay_p99_ms',
    help: 'Độ trễ event loop p99',
    registers: [this.registry],
  });

  // --- Outbox -------------------------------------------------------------
  readonly outboxPending = new Gauge({
    name: 'outbox_pending_events',
    help: 'Event chưa publish. Tăng dần = Kafka hoặc publisher đang có vấn đề',
    registers: [this.registry],
  });

  private readonly loopDelay = monitorEventLoopDelay({ resolution: 20 });
  private lastElu = performance.eventLoopUtilization();

  onModuleInit() {
    // CPU, heap, GC, handle count
    collectDefaultMetrics({ register: this.registry });

    this.loopDelay.enable();
    setInterval(() => {
      const elu = performance.eventLoopUtilization(this.lastElu);
      this.lastElu = performance.eventLoopUtilization();
      this.eventLoopUtilization.set(elu.utilization);
      this.eventLoopDelayP99.set(this.loopDelay.percentile(99) / 1e6);
      this.loopDelay.reset();
    }, 10_000).unref();
  }

  /** Gọi trong consumer sau khi xử lý xong một message. */
  recordProcessed(args: {
    topic: string;
    eventType: string;
    durationMs: number;
    occurredAt: string;
    status: 'ok' | 'retry' | 'dlq';
  }) {
    const labels = { topic: args.topic, event_type: args.eventType };
    this.processDuration.observe({ ...labels, status: args.status }, args.durationMs);
    this.messagesTotal.inc({ ...labels, status: args.status });

    const timeLagSec = (Date.now() - new Date(args.occurredAt).getTime()) / 1000;
    this.consumerTimeLag.observe(labels, Math.max(0, timeLagSec));
  }

  /** Bọc một lời gọi dependency để đo. Dùng cho mọi query DB và HTTP call. */
  async timed<T>(dependency: string, operation: string, fn: () => Promise<T>): Promise<T> {
    const end = this.dependencyDuration.startTimer({ dependency, operation });
    try {
      return await fn();
    } finally {
      end();
    }
  }

  metrics(): Promise<string> {
    return this.registry.metrics();
  }
}
