import { randomUUID } from 'node:crypto';
import { createWriteStream } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { once } from 'node:events';
import { parseArgs } from 'node:util';

const { values } = parseArgs({
  options: {
    rows: { type: 'string', default: '10000' },
    customers: { type: 'string', default: '2000' },
    'invalid-ratio': { type: 'string', default: '0.02' },
    out: { type: 'string', default: 'sample-data/orders.csv' },
  },
});

const totalRows = Number(values.rows);
const customerCount = Number(values.customers);
const invalidRatio = Number(values['invalid-ratio']);
const outputPath = path.resolve(values.out);

const STATUSES = ['pending', 'processing', 'shipped', 'delivered', 'cancelled', 'refunded'];
const ONE_YEAR_MS = 365 * 24 * 60 * 60 * 1000;

const randomInt = (max) => Math.floor(Math.random() * max);
const pick = (items) => items[randomInt(items.length)];

function validRow() {
  const customerId = `CUST-${String(randomInt(customerCount) + 1).padStart(5, '0')}`;
  const orderDate = new Date(Date.now() - randomInt(ONE_YEAR_MS)).toISOString();
  const amount = (Math.random() * 2000 + 5).toFixed(2);
  return [randomUUID(), customerId, orderDate, amount, pick(STATUSES)];
}

const BROKEN_ROWS = [
  (row) => [row[0], '', row[2], row[3], row[4]],
  (row) => [row[0], row[1], '2024-02-30T10:00:00Z', row[3], row[4]],
  (row) => [row[0], row[1], 'not-a-date', row[3], row[4]],
  (row) => [row[0], row[1], row[2], '-42.10', row[4]],
  (row) => [row[0], row[1], row[2], 'abc', row[4]],
  (row) => [row[0], row[1], row[2], row[3], 'lost_in_transit'],
  (row) => [row[0], row[1], row[2]],
];

function toCsvLine(fields) {
  return `${fields.map((field) => (/[",\n]/.test(field) ? `"${field.replace(/"/g, '""')}"` : field)).join(',')}\n`;
}

await mkdir(path.dirname(outputPath), { recursive: true });
const output = createWriteStream(outputPath);

const write = async (line) => {
  if (!output.write(line)) await once(output, 'drain');
};

let invalidRows = 0;
await write('order_id,customer_id,order_date,order_amount,status\n');

for (let i = 0; i < totalRows; i += 1) {
  const row = validRow();
  if (Math.random() < invalidRatio) {
    invalidRows += 1;
    await write(toCsvLine(pick(BROKEN_ROWS)(row)));
  } else {
    await write(toCsvLine(row));
  }
}

output.end();
await once(output, 'finish');

console.log(`Wrote ${totalRows} rows (${invalidRows} intentionally invalid) to ${outputPath}`);
