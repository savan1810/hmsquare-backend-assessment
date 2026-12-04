import { config as loadEnv } from 'dotenv';
import { pino } from 'pino';
import { runAllMigrations } from './database/migrator.js';

loadEnv({ quiet: true });
const logger = pino({ base: { service: 'orders-migrations' } });

try {
  await runAllMigrations(logger);
  logger.info('All migrations completed');
} catch (error) {
  logger.fatal({ err: error }, 'Migration run failed');
  process.exitCode = 1;
}
