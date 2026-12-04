import { NestFactory } from '@nestjs/core';
import { config as loadEnv } from 'dotenv';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module.js';
import { APP_CONFIG, type AppConfig } from './config/configuration.js';
import { WorkerService } from './worker/worker.service.js';

// Start the HTTP API server (and the background worker if enabled)
async function bootstrap() {
  loadEnv({ quiet: true });

  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  const logger = app.get(Logger);
  app.useLogger(logger);
  app.enableShutdownHooks();

  const config = app.get<AppConfig>(APP_CONFIG);
  await app.listen(config.port);
  logger.log(`HTTP server listening on port ${config.port}`, 'Bootstrap');

  if (config.worker.runInProcess) {
    app.get(WorkerService).start();
  }
}

await bootstrap();
