import { Module } from '@nestjs/common';
import { JobsModule } from '../jobs/jobs.module.js';
import { OrdersModule } from '../orders/orders.module.js';
import { StorageModule } from '../storage/storage.module.js';
import { IngestionService } from './ingestion.service.js';

@Module({
  imports: [StorageModule, OrdersModule, JobsModule],
  providers: [IngestionService],
  exports: [IngestionService],
})
export class IngestionModule {}
