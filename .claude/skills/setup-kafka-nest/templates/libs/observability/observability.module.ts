import { Controller, Get, Global, Header, Module } from '@nestjs/common';
import { MetricsService } from './metrics.service';

/**
 * Endpoint /metrics cho Prometheus scrape.
 * Mỗi service chạy trên một METRICS_PORT riêng (xem infra/prometheus.yml).
 */
@Controller()
export class MetricsController {
  constructor(private readonly metrics: MetricsService) {}

  @Get('metrics')
  @Header('Content-Type', 'text/plain; version=0.0.4')
  async scrape(): Promise<string> {
    return this.metrics.metrics();
  }

  /**
   * Health check. Trả 503 khi consumer chưa join group xong để orchestrator
   * không route traffic vào instance chưa sẵn sàng.
   */
  @Get('health')
  health() {
    return { status: 'ok', uptime: process.uptime(), pid: process.pid };
  }
}

@Global()
@Module({
  controllers: [MetricsController],
  providers: [MetricsService],
  exports: [MetricsService],
})
export class ObservabilityModule {}
