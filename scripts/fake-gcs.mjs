import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { config as loadEnv } from 'dotenv';

loadEnv({ quiet: true });

const VERSION = '1.56.1';
const RELEASE_URL = `https://github.com/fsouza/fake-gcs-server/releases/download/v${VERSION}`;
const PLATFORM_ASSETS = {
  'win32-x64': 'Windows_amd64',
  'darwin-arm64': 'Darwin_arm64',
  'darwin-x64': 'Darwin_amd64',
  'linux-x64': 'Linux_amd64',
  'linux-arm64': 'Linux_arm64',
};

const EMULATOR_ROOT = path.resolve('.gcs-emulator');
const BIN_DIR = path.join(EMULATOR_ROOT, 'bin', VERSION);
const DATA_DIR = path.join(EMULATOR_ROOT, 'data');
const BINARY = path.join(
  BIN_DIR,
  process.platform === 'win32' ? 'fake-gcs-server.exe' : 'fake-gcs-server',
);

function fail(message) {
  console.error(message);
  process.exit(1);
}

const emulatorHost = process.env.GCS_EMULATOR_HOST?.trim().replace(/\/+$/, '');
const bucketName = process.env.GCS_BUCKET?.trim();

if (!emulatorHost) {
  fail('Set GCS_EMULATOR_HOST in .env (for example http://localhost:4443) to use the local GCS emulator.');
}
if (!bucketName) {
  fail('Set GCS_BUCKET in .env (for example local-orders-bucket).');
}

async function download(url) {
  const response = await fetch(url);
  if (!response.ok) {
    throw new Error(`Download failed with HTTP ${response.status}: ${url}`);
  }
  return Buffer.from(await response.arrayBuffer());
}

async function installBinary() {
  if (existsSync(BINARY)) return;

  const asset = PLATFORM_ASSETS[`${process.platform}-${process.arch}`];
  if (!asset) {
    fail(`fake-gcs-server has no prebuilt binary for ${process.platform}-${process.arch}.`);
  }

  const archiveName = `fake-gcs-server_${VERSION}_${asset}.tar.gz`;
  console.log(`Downloading ${archiveName} (first run only)...`);

  const [archive, checksums] = await Promise.all([
    download(`${RELEASE_URL}/${archiveName}`),
    download(`${RELEASE_URL}/checksums.txt`),
  ]);

  const expected = checksums
    .toString('utf8')
    .split('\n')
    .map((line) => line.trim().split(/\s+/))
    .find(([, name]) => name === archiveName)?.[0];
  const actual = createHash('sha256').update(archive).digest('hex');

  if (!expected || expected !== actual) {
    fail(`Checksum mismatch for ${archiveName}; refusing to use the download.`);
  }

  await mkdir(BIN_DIR, { recursive: true });
  await writeFile(path.join(BIN_DIR, archiveName), archive);
  await promisify(execFile)('tar', ['-xzf', archiveName], { cwd: BIN_DIR });
  await rm(path.join(BIN_DIR, archiveName));

  console.log(`Installed fake-gcs-server ${VERSION} (SHA-256 checksum verified)`);
}

async function isRunning() {
  try {
    const response = await fetch(`${emulatorHost}/storage/v1/b`);
    return response.ok;
  } catch {
    return false;
  }
}

async function waitUntilRunning() {
  for (let attempt = 0; attempt < 50; attempt += 1) {
    if (await isRunning()) return;
    await sleep(200);
  }
  fail(`fake-gcs-server did not start on ${emulatorHost}`);
}

async function ensureBucket() {
  const existing = await fetch(`${emulatorHost}/storage/v1/b/${encodeURIComponent(bucketName)}`);
  if (existing.ok) {
    console.log(`Bucket "${bucketName}" is ready`);
    return;
  }

  const created = await fetch(`${emulatorHost}/storage/v1/b?project=local-emulator`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ name: bucketName }),
  });
  if (!created.ok) {
    fail(`Could not create bucket "${bucketName}": HTTP ${created.status} ${await created.text()}`);
  }
  console.log(`Created bucket "${bucketName}"`);
}

function printUsage() {
  console.log(`Local GCS emulator running at ${emulatorHost}`);
  console.log(`  Uploaded files are stored in ${path.join(DATA_DIR, bucketName)}`);
  console.log(`  List objects in the browser: ${emulatorHost}/storage/v1/b/${bucketName}/o`);
}

if (await isRunning()) {
  await ensureBucket();
  printUsage();
  console.log('(The emulator was already running; nothing else to start.)');
  process.exit(0);
}

await installBinary();
await mkdir(DATA_DIR, { recursive: true });

const port = new URL(emulatorHost).port || '4443';
const emulator = spawn(
  BINARY,
  [
    '-scheme', 'http',
    '-port', port,
    '-backend', 'filesystem',
    '-filesystem-root', DATA_DIR,
    '-external-url', emulatorHost,
    '-log-level', 'warn',
  ],
  { stdio: 'inherit' },
);

emulator.on('exit', (code) => {
  console.log(`fake-gcs-server stopped (exit code ${code ?? 0})`);
  process.exit(code ?? 0);
});

const stopEmulator = () => emulator.kill();
process.on('SIGINT', stopEmulator);
process.on('SIGTERM', stopEmulator);

await waitUntilRunning();
await ensureBucket();
printUsage();
console.log('Press Ctrl+C to stop.');
