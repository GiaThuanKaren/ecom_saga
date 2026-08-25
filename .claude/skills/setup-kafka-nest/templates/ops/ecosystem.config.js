/**
 * Cấu hình PM2 cho worker Kafka.
 *
 * Hai tham số sống còn:
 *  - exec_mode: 'cluster'  => mới dùng được `pm2 scale <app> <n>`
 *  - kill_timeout          => phải LỚN HƠN thời gian xử lý một batch, nếu không
 *                             SIGKILL sẽ cắt ngang, offset chưa commit và message
 *                             đang xử lý dở sẽ chạy lại ở worker khác.
 */
module.exports = {
  apps: [
    {
      name: 'api-gateway',
      script: 'dist/apps/api-gateway/main.js',
      exec_mode: 'cluster',
      instances: 2,
      env: { NODE_ENV: 'production', GATEWAY_PORT: 3000, METRICS_PORT: 9464 },
    },
    {
      name: 'order-worker',
      script: 'dist/apps/order-service/main.js',
      exec_mode: 'cluster',
      instances: 2,          // autoscaler.js sẽ điều chỉnh con số này
      kill_timeout: 30_000,  // thời gian drain trước khi bị kill
      wait_ready: true,      // chờ process.send('ready') rồi mới coi là online
      listen_timeout: 10_000,
      max_memory_restart: '512M',
      env: {
        NODE_ENV: 'production',
        METRICS_PORT: 9465,
        KAFKA_CONCURRENCY: 4, // tăng khi ELU thấp mà lag cao
      },
    },
    {
      name: 'payment-worker',
      script: 'dist/apps/payment-service/main.js',
      exec_mode: 'cluster',
      instances: 2,
      kill_timeout: 30_000,
      env: { NODE_ENV: 'production', METRICS_PORT: 9466, KAFKA_CONCURRENCY: 4 },
    },
    {
      name: 'autoscaler',
      script: '.claude/skills/setup-kafka-nest/templates/ops/autoscaler.js',
      exec_mode: 'fork',
      instances: 1,          // CHỈ một instance, nhiều instance sẽ đánh nhau
      env: { NODE_ENV: 'production' },
    },
  ],
};
