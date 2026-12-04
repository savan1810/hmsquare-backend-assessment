import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { promisify } from 'node:util';
import EmbeddedPostgres from 'embedded-postgres';

const PLATFORM_PACKAGES = {
  'win32-x64': 'windows-x64',
  'darwin-arm64': 'darwin-arm64',
  'darwin-x64': 'darwin-x64',
  'linux-x64': 'linux-x64',
  'linux-arm64': 'linux-arm64',
};

const DATA_ROOT = path.resolve('.local-postgres');
const USER = 'orders';
const PASSWORD = 'orders';

const INSTANCES = [
  { name: 'meta', port: 5432, database: 'orders_meta' },
  { name: 'shard-0', port: 5433, database: 'orders_shard_0' },
  { name: 'shard-1', port: 5434, database: 'orders_shard_1' },
  { name: 'shard-2', port: 5435, database: 'orders_shard_2' },
];

async function stopLeftoverServer(databaseDir) {
  if (!existsSync(path.join(databaseDir, 'postmaster.pid'))) return;

  const platformPackage = PLATFORM_PACKAGES[`${process.platform}-${process.arch}`];
  if (!platformPackage) return;

  const { pg_ctl } = await import(`@embedded-postgres/${platformPackage}`);
  try {
    await promisify(execFile)(pg_ctl, ['stop', '-D', databaseDir, '-m', 'fast']);
    console.log(`  stopped a leftover server in ${databaseDir}`);
  } catch {
    return;
  }
}

async function startInstance({ name, port, database }) {
  const databaseDir = path.join(DATA_ROOT, name);
  await stopLeftoverServer(databaseDir);
  const server = new EmbeddedPostgres({
    databaseDir,
    port,
    user: USER,
    password: PASSWORD,
    persistent: true,
    onLog: () => {},
  });

  const alreadyInitialised = existsSync(path.join(databaseDir, 'PG_VERSION'));
  if (!alreadyInitialised) {
    await server.initialise();
  }
  await server.start();

  if (!alreadyInitialised) {
    await server.createDatabase(database);
  }

  console.log(`  ${name.padEnd(8)} postgres://${USER}:${PASSWORD}@localhost:${port}/${database}`);
  return server;
}

console.log('Starting local PostgreSQL instances...');
const servers = [];
for (const instance of INSTANCES) {
  servers.push(await startInstance(instance));
}
console.log('All PostgreSQL instances are running. Press Ctrl+C to stop them.');

let stopping = false;
async function stopAll() {
  if (stopping) return;
  stopping = true;
  console.log('\nStopping PostgreSQL instances...');
  await Promise.allSettled(servers.map((server) => server.stop()));
  process.exit(0);
}

process.on('SIGINT', stopAll);
process.on('SIGTERM', stopAll);
setInterval(() => {}, 1 << 30);
