import { Module, ValidationPipe } from '@nestjs/common';
import { APP_PIPE } from '@nestjs/core';
import { createLoggerModule } from './common/logging/logger.module.js';
import { AppConfigModule } from './config/config.module.js';
import { DatabaseModule } from './database/database.module.js';
import { HealthModule } from './health/health.module.js';
import { OrdersModule } from './orders/orders.module.js';
import { UploadsModule } from './uploads/uploads.module.js';
import { WorkerModule } from './worker/worker.module.js';

@Module({
  imports: [
    AppConfigModule,
    createLoggerModule(),
    DatabaseModule,
    WorkerModule,
    UploadsModule,
    OrdersModule,
    HealthModule,
  ],
  providers: [
    { provide: APP_PIPE, useValue: new ValidationPipe({ transform: true, whitelist: true }) },
  ],
})
export class AppModule {}
