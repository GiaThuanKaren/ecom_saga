import { Global, Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import kafkaConfig from './kafka.config';
import { KafkaProducerService } from './kafka-producer.service';
import { KafkaAdminService } from './kafka-admin.service';

/**
 * Import một lần ở AppModule của mỗi service.
 * Global để consumer/producer không phải import lại ở từng feature module.
 */
@Global()
@Module({
  imports: [ConfigModule.forFeature(kafkaConfig)],
  providers: [KafkaProducerService, KafkaAdminService],
  exports: [KafkaProducerService, KafkaAdminService],
})
export class KafkaModule {}
