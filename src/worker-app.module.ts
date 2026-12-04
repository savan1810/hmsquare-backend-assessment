import { Module } from '@nestjs/common';
import { createLoggerModule } from './common/logging/logger.module.js';
import { AppConfigModule } from './config/config.module.js';
import { DatabaseModule } from './database/database.module.js';
import { WorkerModule } from './worker/worker.module.js';

@Module({
  imports: [AppConfigModule, createLoggerModule(), DatabaseModule, WorkerModule],
})
export class WorkerAppModule {}
