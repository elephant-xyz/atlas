import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CarReader } from '@ipld/car';
import * as dagJson from '@ipld/dag-json';
import { CID } from 'multiformats/cid';
import * as raw from 'multiformats/codecs/raw';
import { isPackageList, packagesOf } from '../scripts/packages.mjs';
import { publishable } from '../scripts/publish-index.mjs';
import { s3Client } from '../scripts/s3.mjs';
import { TransferFailed, planTransfers, transferOne } from '../scripts/transfer-roots.mjs';
import { verifyGroup } from '../scripts/verify-roots.mjs';
import { block, car, fakeS3, page } from './helpers.mjs';

const G = 'https://gw.test';
const PATH = 'counties/FL/lee.json';
const text = (value) => block(new TextEncoder().encode(value), raw);
const linksOf = (node) => (CID.asCID(node) ? [node] : node && typeof node === 'object' ? Object.values(node).flatMap(linksOf) : []);

/**
 * Mortgages in one package per year: `years` is { 2025: [1, 2] }, record numbers. A fake gateway
 * serves every block, record and package; `edit` changes the list before it is encoded.
 */
async function world(years, { edit = () => {}, codec = raw } = {}) {
  const w = { fetched: [], log: [], routes: new Map(), years: {}, links: new Map() };
  // What IPFS follows from a block: the links of DAG-JSON, nothing in a raw block.
  const linked = (b) => w.links.set(String(b.cid), b.cid.code === dagJson.code ? linksOf(dagJson.decode(b.bytes)).map(String) : []);
  const serve = (b) => (linked(b), w.routes.set(`${b.cid}?format=raw`, b.bytes));
  w.schema = await text(JSON.stringify({ title: 'Mortgage', properties: { label: {}, relationships: {} } }));
  w.part = await text('parquet');
  const schema = String(w.schema.cid);
  const packages = {};
  let total = 0;
  for (const [year, numbers] of Object.entries(years)) {
    const records = await Promise.all(numbers.map((n) => block({ entities: {}, label: 'Mortgage', n, relationships: {} })));
    const shard = await block({ groups: records.map((r) => r.cid) });
    const index = await block({ count: records.length, label: 'DataGroupIndex', schema, shards: [shard.cid], version: 2 });
    for (const b of [index, shard]) serve(b);
    for (const r of records) (linked(r), w.routes.set(`${r.cid}?format=car`, await car(r.cid, [r])));
    w.routes.set(`${index.cid}?format=car`, await car(index.cid, [index, shard, ...records]));
    w.routes.set(`${index.cid}/shards/0?format=car`, await car(shard.cid, [shard, ...records]));
    w.years[year] = { cid: String(index.cid), records: records.map((r) => String(r.cid)) };
    packages[year] = { cid: index.cid, count: records.length };
    total += records.length;
  }
  const node = { count: total, label: 'DataGroupPackages', packages, schema, version: 1 };
  edit(node, w);
  w.list = codec === raw ? await block(dagJson.encode(node), raw) : await block(node);
  w.cid = String(w.list.cid);
  const tables = await block(dagJson.encode({ codec: 'zstd', county_root: w.list.cid, label: 'CountyTables', tables: { loan: { parts: [{ bytes: 7, cid: w.part.cid, rows: 1 }], rows: 1 } }, version: 1 }), raw);
  for (const b of [w.schema, w.part, w.list, tables]) serve(b);
  w.group = { cid: w.cid, schema, tables: String(tables.cid) };
  w.pages = [{ path: PATH, page: page({ groups: { mortgage: w.group } }) }];
  w.fetch = async (url) => {
    const path = url.slice(`${G}/ipfs/`.length);
    w.fetched.push(path);
    return w.routes.has(path) ? new Response(w.routes.get(path)) : new Response('no', { status: 504 });
  };
  w.deps = { fetch: w.fetch, gateways: [G], deadlineMs: 0, sleep: async () => {}, log: (l) => w.log.push(l) };
  w.cars = 0;
  w.verify = (base, extra) => verifyGroup({ key: 'mortgage', ...w.group, base, ...extra }, {
    ...w.deps, byRecord: true, parallel: 2, recordParallel: 2, recordBatch: 10, csv: 'e.csv',
    manifest: { Mortgage: { ipfsCid: schema, type: 'dataGroup' } }, validateCar: () => (w.cars++, { ok: true, report: 'ok' }), ...extra?.deps,
  });
  return w;
}

/** Filebase as the S3 import sees it: a root is pinned only if its CAR holds every block it links to. */
async function filebase(t, w) {
  const s3 = await fakeS3({
    pins: (_root, blocks) => ([...blocks].every((cid) => w.links.get(cid).every((link) => blocks.has(link))) ? 'pinned' : 'failed'),
  });
  t.after(s3.close);
  const tmp = mkdtempSync(join(tmpdir(), 'atlas-packages-'));
  const rpc = async (path) => {
    const cid = new URL(`x:?${path.split('?')[1]}`).searchParams.get('arg');
    if (!s3.pinned.has(cid)) throw new Error(`pin/ls: ${cid} is not pinned`);
    return [{ Keys: { [cid]: { Type: 'recursive' } } }];
  };
  const client = s3Client({ endpoint: s3.url, accessKey: 'AK', secretKey: 'SK', log: () => {}, sleep: async () => {} });
  return { s3, tmp, deps: { ...w.deps, rpc, s3: client, tmp, bucket: 'b', pinPollMs: 1, pinMs: 50, parallel: 2, s3PartBytes: 5 * 1024 * 1024, s3Parallel: 2 } };
}

const archiveOf = (w, index = null) => planTransfers(w.pages, index).targets.find((t) => t.kind === 'archive');

test('a list is a raw block with the packages by name; anything else is refused', async () => {
  const w = await world({ 2026: [3], 2025: [1, 2] });
  assert.ok(isPackageList(w.cid));
  assert.ok(!isPackageList(w.years[2025].cid));
  const node = () => dagJson.decode(w.list.bytes);
  assert.deepEqual(packagesOf(node(), w.group.schema), [
    { name: '2025', cid: w.years[2025].cid, count: 2 },
    { name: '2026', cid: w.years[2026].cid, count: 1 },
  ]);
  const refused = (edit, reason) => {
    const n = node();
    edit(n);
    assert.throws(() => packagesOf(n, w.group.schema), reason);
  };
  refused((n) => (n.label = 'CountyTables'), /DataGroupPackages version 1/);
  refused((n) => (n.note = 1), /only count, label/);
  refused((n) => (n.schema = 'other'), /disagrees with page schema/);
  refused((n) => (n.packages = {}), /non-empty/);
  refused((n) => (n.count = 4), /count 4 disagrees with the 3 records/);
  refused((n) => (n.packages['../x'] = n.packages[2025]), /package name/);
  refused((n) => (n.packages[2025].cid = String(n.packages[2025].cid)), /archive link/);
  refused((n) => (n.packages[2025].cid = w.part.cid), /archive link/);
  refused((n) => (n.packages[2025].count = 0), /and a count/);
  refused((n) => (n.packages[2024] = n.packages[2025]), /repeats archive/);
});

test('every package is copied as an archive of its own, then the list alone', async (t) => {
  const w = await world({ 2025: [1, 2], 2026: [3] });
  const { s3, tmp, deps } = await filebase(t, w);
  await transferOne(archiveOf(w), deps);
  assert.deepEqual([...s3.pinned], [w.years[2025].cid, w.years[2026].cid, w.cid]);
  const keys = [...s3.objects.keys()];
  assert.ok(keys.every((k) => k.includes('import/FL-lee-mortgage-')), keys.join());
  const reader = await CarReader.fromBytes([...s3.objects.values()].at(-1).body);
  const blocks = [];
  for await (const b of reader.blocks()) blocks.push(String(b.cid));
  assert.deepEqual(blocks, [w.cid], 'the list goes up without the packages');
  assert.deepEqual(readdirSync(tmp), []);
});

test('only the new package and the new list are copied when one year changes', async (t) => {
  const before = await world({ 2025: [1, 2], 2026: [3] });
  const after = await world({ 2025: [1, 2], 2026: [3, 4] });
  const { s3, deps } = await filebase(t, after);
  for (const cid of [before.years[2025].cid, before.years[2026].cid, before.cid]) s3.pinned.add(cid);
  await transferOne(archiveOf(after), deps);
  assert.equal(s3.objects.size, 2);
  assert.ok(s3.pinned.has(after.years[2026].cid) && s3.pinned.has(after.cid));
  assert.ok(!after.fetched.some((path) => path.startsWith(after.years[2025].cid)), 'the unchanged package is not read');
});

test('a list with IPFS links needs all packages in its upload; as a raw block it goes up alone', async (t) => {
  const years = { 2025: [1], 2026: [2] };
  const upload = async (codec, whole) => {
    const w = await world(years, { codec });
    const { s3, tmp, deps } = await filebase(t, w);
    for (const { cid } of Object.values(w.years)) s3.pinned.add(cid); // the bucket has them already
    const packages = [];
    for (const { cid } of whole ? Object.values(w.years) : []) {
      for await (const b of (await CarReader.fromBytes(w.routes.get(`${cid}?format=car`))).blocks()) packages.push(b);
    }
    const file = join(tmp, 'list.car');
    writeFileSync(file, await car(w.list.cid, [w.list, ...packages]));
    await deps.s3.uploadFile('b', 'list.car', file, { metadata: { import: 'car' }, partBytes: 5 * 1024 * 1024, parallel: 1, completeTimeoutMs: 1000 });
    return s3.pinned.has(w.cid);
  };
  assert.equal(await upload(dagJson, false), false);
  assert.equal(await upload(dagJson, true), true);
  assert.equal(await upload(raw, false), true);
});

test('a pinned list cannot publish the group until every package is pinned too', async () => {
  const w = await world({ 2025: [1, 2], 2026: [3] });
  const pins = new Set([w.cid, w.group.tables, String(w.part.cid), w.years[2025].cid]);
  const check = () => publishable(w.pages, null, { ...w.deps, pinned: async (cid) => ({ pinned: pins.has(cid), why: 'not listed' }) });
  const { left } = await check();
  assert.equal(left[0].root, w.years[2026].cid);
  pins.add(w.years[2026].cid);
  assert.deepEqual((await check()).left, []);
});

test('a malformed list stays out of the index and is not copied', async (t) => {
  const w = await world({ 2025: [1] }, { edit: (node) => (node.count = 9) });
  const { s3, deps } = await filebase(t, w);
  await assert.rejects(transferOne(archiveOf(w), deps), (e) => e instanceof TransferFailed && /count 9/.test(e.message));
  assert.equal(s3.objects.size, 0);
  const { left } = await publishable(w.pages, null, { ...w.deps, pinned: async () => ({ pinned: true }) });
  assert.equal(left[0].root, w.cid);
  assert.match(left[0].reason, /count 9/);
});

test('an owed list is checked again even when the index already names it', async () => {
  const w = await world({ 2025: [1] });
  const index = { counties: [{ state: 'FL', county: 'lee', fips: '12071', groups: { mortgage: { ...w.group, tables: w.years[2025].cid } } }] };
  assert.equal(archiveOf(w, index)?.cid, w.cid);
});

test('the pull request check downloads only the records main lacks', async () => {
  const w = await world({ 2025: [1, 2], 2026: [3, 4] });
  const old = await world({ 2025: [1, 2], 2026: [3] });
  const whole = await world({ all: [1, 2, 3] });
  for (const other of [old, whole]) for (const [path, bytes] of other.routes) if (!w.routes.has(path)) w.routes.set(path, bytes);
  const records = () => w.fetched.splice(0).filter((path) => path.endsWith('?format=car')).map((path) => path.split('?')[0]);
  await w.verify();
  assert.equal(records().length, 4, 'a new group: every record');
  await w.verify(old.group);
  assert.deepEqual(records(), [w.years[2026].records[1]]);
  await w.verify({ ...whole.group, cid: whole.years.all.cid });
  assert.deepEqual(records(), [w.years[2026].records[1]], 'also when main still has one archive');
});

test('without a private gateway every package is downloaded and checked whole', async () => {
  const w = await world({ 2025: [1, 2], 2026: [3] });
  await w.verify(undefined, { deps: { byRecord: false } });
  assert.equal(w.cars, 2);
});

test('the pull request check refuses a wrong count, a record in two packages and `car`', async () => {
  const count = await world({ 2025: [1, 2], 2026: [3] }, { edit: (node) => ((node.packages[2025].count = 1), (node.packages[2026].count = 2)) });
  await assert.rejects(count.verify(), /package 2025 has 2 records, listed with 1/);
  const twice = await world({ 2025: [1, 2], 2026: [2, 3] });
  await assert.rejects(twice.verify(), /is in packages 2025 and 2026/);
  const w = await world({ 2025: [1] });
  await assert.rejects(w.verify(undefined, { car: String(w.part.cid) }), /cannot have `car`/);
});
