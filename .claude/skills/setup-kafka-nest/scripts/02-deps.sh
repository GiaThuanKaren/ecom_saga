#!/usr/bin/env bash
# Cài dependencies cho toàn workspace + thêm npm scripts tiện dụng.
set -euo pipefail

[ -f nest-cli.json ] || { echo "Chưa scaffold. Chạy 01-scaffold.sh trước."; exit 1; }

info() { printf '\n\033[36m==> %s\033[0m\n' "$1"; }

info "Runtime dependencies"
npm install \
  kafkajs \
  @prisma/client \
  @nestjs/config joi \
  class-validator class-transformer \
  @nestjs/swagger \
  prom-client \
  nestjs-pino pino-http pino-pretty \
  uuid

info "Observability / tracing"
npm install \
  @opentelemetry/sdk-node \
  @opentelemetry/auto-instrumentations-node \
  @opentelemetry/exporter-trace-otlp-http \
  @opentelemetry/semantic-conventions

info "Dev dependencies"
npm install -D \
  prisma \
  @types/uuid \
  @nestjs/testing \
  supertest @types/supertest

info "Thêm npm scripts"
node <<'NODE'
const fs = require('fs');
const pkg = JSON.parse(fs.readFileSync('package.json', 'utf8'));
const services = ['order-service', 'payment-service', 'inventory-service', 'notification-service', 'analytics-service'];

pkg.scripts = pkg.scripts || {};
Object.assign(pkg.scripts, {
  'infra:up':   'bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh up',
  'infra:down': 'bash .claude/skills/setup-kafka-nest/scripts/04-infra.sh down',
  'infra:logs': 'docker compose -f infra/docker-compose.yml logs -f',
  'verify':     'bash .claude/skills/setup-kafka-nest/scripts/verify.sh',
  'build:all':  'nest build api-gateway && ' + services.map(s => `nest build ${s}`).join(' && '),
});

// Prisma script cho từng service: generate / migrate / studio
for (const s of services) {
  const short = s.replace('-service', '');
  const schema = `apps/${s}/prisma/schema.prisma`;
  pkg.scripts[`prisma:${short}:generate`] = `prisma generate --schema ${schema}`;
  pkg.scripts[`prisma:${short}:migrate`]  = `prisma migrate dev --schema ${schema}`;
  pkg.scripts[`prisma:${short}:studio`]   = `prisma studio --schema ${schema}`;
  pkg.scripts[`prisma:${short}:status`]   = `prisma migrate status --schema ${schema}`;
}
pkg.scripts['prisma:generate:all'] = services
  .map(s => `npm run prisma:${s.replace('-service', '')}:generate`).join(' && ');

fs.writeFileSync('package.json', JSON.stringify(pkg, null, 2) + '\n');
console.log('  đã thêm ' + Object.keys(pkg.scripts).length + ' scripts');
NODE

echo
echo "Bước tiếp: bash .claude/skills/setup-kafka-nest/scripts/03-prisma.sh"
