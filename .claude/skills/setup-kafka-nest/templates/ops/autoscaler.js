#!/usr/bin/env node
/**
 * Autoscaler cho worker Kafka chạy bằng PM2.
 * Đọc consumer lag mỗi chu kỳ và gọi `pm2 scale` để tăng/giảm số instance.
 *
 * Chạy:  pm2 start .claude/.../templates/ops/autoscaler.js --name autoscaler
 *
 * Ba nguyên tắc đã cài sẵn:
 *  1. Scale theo LAG, không theo CPU. CPU thấp mà lag cao (chờ DB) là tín hiệu
 *     cần thêm worker — CPU không nói cho bạn biết điều đó.
 *  2. Scale UP nhanh, scale DOWN chậm. Mỗi lần scale gây rebalance stop-the-world;
 *     scale xuống hấp tấp rồi phải lên lại là lãng phí kép.
 *  3. maxWorkers KHÔNG ĐƯỢC vượt số partition. Worker thứ N+1 sẽ ngồi không.
 */
const { Kafka } = require('kafkajs');
const pm2 = require('pm2');

const CONFIG = {
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  pollIntervalMs: 30_000,
  scaleUpCooldownMs: 60_000,     // rebalance ~vài giây, chờ ổn định rồi mới xét tiếp
  scaleDownCooldownMs: 300_000,  // xuống chậm hơn 5 lần: tránh flapping
  pools: [
    {
      app: 'order-worker',
      group: 'order-workers',
      topic: 'order.created',
      minWorkers: 1,
      maxWorkers: 12,        // <= số partition của topic
      lagPerWorker: 5_000,   // hiệu chỉnh theo throughput đo được, đừng đoán
    },
    {
      app: 'payment-worker',
      group: 'payment-workers',
      topic: 'payment.requested',
      minWorkers: 1,
      maxWorkers: 12,
      lagPerWorker: 2_000,
    },
  ],
};

const kafka = new Kafka({ clientId: 'autoscaler', brokers: CONFIG.brokers });
const admin = kafka.admin();
const lastScaleAt = new Map();

async function getLagStats(group, topic) {
  const [latest, committed] = await Promise.all([
    admin.fetchTopicOffsets(topic),
    admin.fetchOffsets({ groupId: group, topics: [topic] }),
  ]);

  const committedMap = new Map(
    committed[0].partitions.map((p) => [p.partition, Number(p.offset)]),
  );

  const lags = latest.map((p) => {
    const c = committedMap.get(p.partition) ?? 0;
    return Math.max(0, Number(p.offset) - (c < 0 ? 0 : c));
  });

  const total = lags.reduce((a, b) => a + b, 0);
  const max = Math.max(...lags, 0);
  const avg = lags.length ? total / lags.length : 0;
  // skew > 0.5: lag dồn vào ít partition => HOT KEY. Thêm worker vô ích.
  const skew = max > 0 ? (max - avg) / max : 0;

  return { total, max, skew, partitions: lags.length };
}

function currentInstances(appName) {
  return new Promise((resolve, reject) => {
    pm2.list((err, list) => {
      if (err) return reject(err);
      resolve(list.filter((p) => p.name === appName && p.pm2_env.status === 'online').length);
    });
  });
}

function scale(appName, n) {
  return new Promise((resolve, reject) => {
    pm2.scale(appName, n, (err) => (err ? reject(err) : resolve()));
  });
}

async function evaluate(pool) {
  const { total, skew, partitions } = await getLagStats(pool.group, pool.topic);
  const current = await currentInstances(pool.app);

  if (skew > 0.5 && total > pool.lagPerWorker) {
    console.warn(
      `[${pool.app}] skew=${skew.toFixed(2)} — lag dồn vào ít partition. ` +
        `Đây là HOT KEY, thêm worker sẽ không giúp. Xem lại partition key.`,
    );
  }

  const cap = Math.min(pool.maxWorkers, partitions); // không vượt số partition
  const desired = Math.min(cap, Math.max(pool.minWorkers, Math.ceil(total / pool.lagPerWorker)));

  if (desired === current) return;

  const last = lastScaleAt.get(pool.app) ?? 0;
  const cooldown = desired > current ? CONFIG.scaleUpCooldownMs : CONFIG.scaleDownCooldownMs;
  if (Date.now() - last < cooldown) {
    console.log(`[${pool.app}] muốn ${current}->${desired} nhưng còn trong cooldown`);
    return;
  }

  console.log(`[${pool.app}] lag=${total} scale ${current} -> ${desired}`);
  await scale(pool.app, desired);
  lastScaleAt.set(pool.app, Date.now());
}

async function tick() {
  for (const pool of CONFIG.pools) {
    try {
      await evaluate(pool);
    } catch (err) {
      console.error(`[${pool.app}] lỗi: ${err.message}`);
    }
  }
}

async function main() {
  await admin.connect();
  await new Promise((resolve, reject) => pm2.connect((e) => (e ? reject(e) : resolve())));
  console.log(`Autoscaler chạy, chu kỳ ${CONFIG.pollIntervalMs / 1000}s`);

  await tick();
  const timer = setInterval(tick, CONFIG.pollIntervalMs);

  const shutdown = async () => {
    clearInterval(timer);
    await admin.disconnect();
    pm2.disconnect();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
