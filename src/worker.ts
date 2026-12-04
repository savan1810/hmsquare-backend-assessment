import { NestFactory } from '@nestjs/core';
import { config as loadEnv } from 'dotenv';
import { Logger } from 'nestjs-pino';
import { WorkerAppModule } from './worker-app.module.js';
import { WorkerService } from './worker/worker.service.js';

// Start only the background worker, without the HTTP API
async function bootstrap() {
  loadEnv({ quiet: true });

  const app = await NestFactory.createApplicationContext(WorkerAppModule, { bufferLogs: true });
  app.useLogger(app.get(Logger));
  app.enableShutdownHooks();

  app.get(WorkerService).start();
}

await bootstrap();
