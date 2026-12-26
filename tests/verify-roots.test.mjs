import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CarReader } from '@ipld/car';
import { CID } from 'multiformats/cid';
import * as raw from 'multiformats/codecs/raw';
import { gatewayClient } from '../scripts/gateways.mjs';
import {
  fetchSchemaManifest,
  latestDataGroups,
  normalizeGroupName,
  publicationBaseRef,
  requiresLatestSchema,
  verifyGroup,
  wasPublishedInIndex,
} from '../scripts/verify-roots.mjs';
import { block, car } from './helpers.mjs';

const G = 'https://gw.test';
const G2 = 'https://gw2.test';
const SCHEMA_DOC = { title: 'County', type: 'object', properties: { label: { type: 'string' }, relationships: { type: 'object' } } };
const SEED_SCHEMA_DOC = { title: 'Seed', type: 'object', properties: { label: { type: 'string' }, relationships: { type: 'object' } } };

/** A consistent archive + schema + tables world served by a stubbed gateway; `edit` mutates it before wiring. */
async function world(edit = () => {}) {
  const w = {};
  w.schema = await block(new TextEncoder().encode(JSON.stringify(SCHEMA_DOC)), raw);
  w.seedSchema = await block(new TextEncoder().encode(JSON.stringify(SEED_SCHEMA_DOC)), raw);
  w.property = await block({ label: 'Seed', relationships: {} });
  w.groupRoot = await block({ label: 'County', relationships: {} });
  w.indexLabel = 'CountyIndex';
  w.partA = await block(new TextEncoder().encode('parquet-a'), raw);
  w.partB = await block(new TextEncoder().encode('parquet-b'), raw);
  await edit(w);
  w.dataGroups ??= {
    [w.schema.cid.toString()]: w.groupRoot.cid,
    [w.seedSchema.cid.toString()]: w.property.cid,
  };
  w.manifest ??= {
    County: { ipfsCid: w.schema.cid.toString(), type: 'dataGroup' },
    Seed: { ipfsCid: w.seedSchema.cid.toString(), type: 'dataGroup' },
  };
  w.extraBlocks ??= [];
  w.entry ??= { property_cid: w.property.cid, data_groups: w.dataGroups };
  w.shard = await block(w.v2 ? { groups: [w.groupRoot.cid] } : { properties: [w.entry] });
  w.index = await block(w.v2 ? { label: 'DataGroupIndex', version: 2, schema: w.schema.cid.toString(), count: 1, shards: [w.shard.cid], ...w.v2 } : { label: w.indexLabel, properties: 1, shards: [w.shard.cid], version: 1 });
  w.tables = await block({ label: 'CountyTables', county_root: w.tablesCountyRoot ?? w.index.cid, codec: 'zstd', tables: { address: { rows: 1, parts: [{ cid: w.partA.cid, bytes: 9, rows: 1 }] }, deed: { rows: 1, parts: [{ cid: w.partB.cid, bytes: 9, rows: 1 }] } } });
  const carBytes = await car(w.index.cid, [w.index, w.shard, w.property, w.groupRoot, ...w.extraBlocks]);
  w.routes = {
    [`${w.index.cid}?format=car`]: () => new Response(carBytes),
    [`${w.schema.cid}?format=raw`]: () => new Response(w.schema.bytes),
    [`${w.tables.cid}?format=raw`]: () => new Response(w.tables.bytes),
    // Like ipfs.io, dweb.link and w3s.link: the trustless form serves the block, the plain
    // form is refused with 429 and a 15-minute Retry-After.
    [`${w.partA.cid}?format=raw`]: () => new Response(w.partA.bytes),
    [`${w.partB.cid}?format=raw`]: () => new Response(w.partB.bytes),
    [`${w.partA.cid}`]: () => new Response('refused', { status: 429, headers: { 'retry-after': '900' } }),
    [`${w.partB.cid}`]: () => new Response('refused', { status: 429, headers: { 'retry-after': '900' } }),
  };
  w.fetched = [];
  w.fetch = async (url) => {
    w.fetched.push(url);
    const path = url.replace(/^https:\/\/[^/]+\/ipfs\//, '');
    return w.routes[path] ? w.routes[path]() : new Response('no', { status: 504 });
  };
  w.log = [];
  let t = 0;
  w.deps = { fetch: w.fetch, gateways: [G], deadlineMs: 60_000, manifest: w.manifest, validateCar: () => ({ ok: true, report: 'CAR passed every check' }), csv: 'e.csv', log: (l) => w.log.push(l), sleep: async (ms) => (t += ms), now: () => t };
  w.group = { key: 'county', cid: w.index.cid.toString(), schema: w.schema.cid.toString(), tables: w.tables.cid.toString() };
  return w;
}

test('a consistent archive passes: CAR by root, CLI, local shape, schema and tables by CID, every part by CID', async () => {
  const w = await world();
  await verifyGroup(w.group, w.deps);
  assert.ok(w.log.some((l) => l.startsWith(`downloaded ${G}/ipfs/${w.index.cid}?format=car`)), w.log.join('\n'));
  assert.ok(w.log.includes('checked 2 part(s) by CID'), w.log.join('\n'));
  assert.ok(w.fetched.every((u) => !u.includes('/shards/') && !u.includes('/tables/')), 'nothing resolved by path: ' + w.fetched.join('\n'));
  assert.ok(w.fetched.includes(`${G}/ipfs/${w.partA.cid}?format=raw`), 'parts are fetched in the trustless form');
  assert.ok(!w.fetched.some((u) => u.endsWith(`/ipfs/${w.partA.cid}`)), 'parts are never fetched in the plain form, which public gateways refuse');
});

test('raw tables require CID links even when the text of a part CID resolves', async () => {
  const w = await world();
  const node = JSON.parse(Buffer.from(w.tables.bytes));
  node.tables.address.parts[0].cid = String(w.partA.cid);
  const manifest = await block(Buffer.from(JSON.stringify(node)), raw);
  w.routes[`${manifest.cid}?format=raw`] = () => new Response(manifest.bytes);
  await assert.rejects(verifyGroup({ ...w.group, tables: String(manifest.cid) }, w.deps), /address\/parts\/0.*CID link/);
});

test('verification reads raw tables and checks each distinct part directly once', async () => {
  const w = await world();
  const node = JSON.parse(Buffer.from(w.tables.bytes));
  node.tables.other = node.tables.address;
  const manifest = await block(Buffer.from(JSON.stringify(node)), raw);
  w.routes[`${manifest.cid}?format=raw`] = () => new Response(manifest.bytes);
  await verifyGroup({ ...w.group, tables: String(manifest.cid) }, w.deps);
  assert.deepEqual(w.fetched.filter((url) => url.includes(String(w.partA.cid)) || url.includes(String(w.partB.cid))), [
    `${G}/ipfs/${w.partA.cid}?format=raw`, `${G}/ipfs/${w.partB.cid}?format=raw`,
  ]);
});

test('an unserved root fails at the download with "not available from any gateway"', async () => {
  const w = await world();
  const fetch = async () => new Response('', { status: 504 });
  await assert.rejects(verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2] }), (e) => e.message.includes(`/ipfs/${w.index.cid}?format=car not available from any gateway within 1 min`) && e.message.includes(`${G2}/ipfs/${w.index.cid}?format=car: HTTP 504`));
});

test('a 2xx with an empty or root-less CAR counts as that gateway failing; the next gateway serves it', async () => {
  const w = await world();
  const fetch = async (url, init) => {
    if (url.startsWith(G) && url.endsWith('?format=car')) return new Response('', { status: 200 });
    return w.fetch(url, init);
  };
  const cli = [];
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2], validateCar: (f) => (cli.push(f), { ok: true, report: 'ok' }) });
  assert.ok(w.log.some((l) => l === `${G}/ipfs/${w.index.cid}?format=car: empty body (0 bytes)`), w.log.join('\n'));
  assert.ok(w.log.some((l) => l.startsWith(`downloaded ${G2}/ipfs/${w.index.cid}?format=car`)), w.log.join('\n'));
  assert.equal(cli.length, 1, 'the CLI ran once, on the good CAR');

  const other = await block({ label: 'CountyIndex', shards: [] });
  const wrongRoot = await world();
  const bad = async (url, init) => (url.endsWith('?format=car') ? new Response(await car(other.cid, [other])) : wrongRoot.fetch(url, init));
  await assert.rejects(verifyGroup(wrongRoot.group, { ...wrongRoot.deps, fetch: bad, deadlineMs: 5_000 }), (e) => e.message.includes(`/ipfs/${wrongRoot.index.cid}?format=car not available from any gateway within`) && e.message.includes('every gateway is rate limiting'));
  assert.ok(wrongRoot.log.some((l) => l.includes(`CAR roots are [${other.cid}]`)), wrongRoot.log.join('\n'));
});

test('a CLI failure stops the gate before the shape checks', async () => {
  const w = await world();
  await assert.rejects(verifyGroup(w.group, { ...w.deps, validateCar: () => ({ ok: false, report: 'lexicon errors: 25' }) }), { message: `archive ${w.index.cid}: elephant-cli validate failed; see e.csv` });
  assert.ok(w.fetched.every((u) => u === `${G}/ipfs/${w.index.cid}?format=raw` || u === `${G}/ipfs/${w.index.cid}?format=car`), 'only the archive was fetched: the root-block probe, then the CAR: ' + w.fetched.join('\n'));
  assert.equal(w.fetched.filter((u) => u.endsWith('?format=car')).length, 1, 'the CAR once');
});

test('a root that is not a CountyIndex fails from the local CAR', async () => {
  const w = await world((w) => { w.indexLabel = 'County'; });
  await assert.rejects(verifyGroup(w.group, w.deps), { message: `archive ${w.index.cid}: label is "County", expected CountyIndex or DataGroupIndex` });
});

test('a schema the property does not carry fails from the local CAR', async () => {
  const w = await world();
  const other = await block(new TextEncoder().encode('{}'), raw);
  const manifest = { ...w.manifest, County: { ipfsCid: other.cid.toString(), type: 'dataGroup' } };
  await assert.rejects(verifyGroup({ ...w.group, schema: other.cid.toString() }, { ...w.deps, manifest }), (e) => e.message.includes(`archive ${w.index.cid} property 0: data_groups keys are [${w.schema.cid}, ${w.seedSchema.cid}]; the page claims schema ${other.cid}`));
});

test('a schema block that is not a data-group schema fails', async () => {
  const w = await world(async (w) => { w.schema = await block(new TextEncoder().encode('{"type":"object"}'), raw); });
  await assert.rejects(verifyGroup(w.group, w.deps), (e) => e.message.includes('not a data-group schema'));
});

test('a tables root pointing at another archive fails', async () => {
  const w = await world(async (w) => { w.tablesCountyRoot = (await block({ label: 'CountyIndex', shards: [] })).cid; });
  await assert.rejects(verifyGroup(w.group, w.deps), (e) => e.message.includes(`county_root is ${w.tablesCountyRoot}, expected ${w.index.cid}`));
});

test('a missing part is reported by its CID after every part was tried', async () => {
  const w = await world();
  delete w.routes[`${w.partB.cid}?format=raw`];
  await assert.rejects(verifyGroup(w.group, w.deps), (e) => e.message.includes(`part(s) not available from any gateway: deed/parts/0 ${w.partB.cid}`));
  assert.ok(w.log.includes('checked 1 part(s) by CID, 1 unavailable'), w.log.join('\n'));
});

test('a slow archive does not use up the retries of the tables parts', async () => {
  const w = await world();
  const serve = w.routes[`${w.partB.cid}?format=raw`];
  let tries = 0;
  w.routes[`${w.partB.cid}?format=raw`] = () => (++tries < 3 ? new Response('no', { status: 504 }) : serve());
  const validateCar = () => {
    w.deps.sleep(w.deps.deadlineMs - 1_000); // the archive took all but a second of its deadline
    return { ok: true, report: '' };
  };
  await verifyGroup(w.group, { ...w.deps, validateCar });
  assert.equal(tries, 3);
  assert.ok(w.log.includes('checked 2 part(s) by CID'), w.log.join('\n'));
});

test('gatewayClient: a 429 puts the gateway on cooldown and is not an attempt; the gateway that answered is preferred next', async () => {
  let t = 0;
  const seen = [];
  const fetch = async (url) => {
    seen.push(url);
    if (url.startsWith(G) && seen.filter((u) => u.startsWith(G)).length === 1) return new Response('', { status: 429, headers: { 'retry-after': '5' } });
    if (url.startsWith(G)) return new Response('ok-from-G');
    return new Response('ok-from-G2');
  };
  const log = [];
  const gw = gatewayClient({ gateways: [G, G2], fetch, deadlineMs: 60_000, sleep: async (ms) => (t += ms), now: () => t, log: (l) => log.push(l) });
  let r = await gw.get('x');
  assert.equal(r.url, `${G2}/ipfs/x`, '429 on G moved to G2 without waiting');
  assert.ok(log.some((l) => l.includes('HTTP 429, backing off 5s')), log.join('\n'));
  r = await gw.get('y');
  assert.equal(r.url, `${G2}/ipfs/y`, 'G2 answered last so it is preferred while G cools down');
  t += 6_000;
  r = await gw.get('z');
  assert.equal(r.url, `${G2}/ipfs/z`, 'preferred gateway still first once G is back');
  const onlyG = gatewayClient({ gateways: [G], fetch: async () => new Response('', { status: 429, headers: { 'retry-after': '5' } }), deadlineMs: 12_000, sleep: async (ms) => (t += ms), now: () => t });
  await assert.rejects(onlyG.get('q'), (e) => e.message.includes('every gateway is rate limiting'));
});

/** A three-shard archive whose gateway serves the root block and each shard CAR, but not the whole archive in one stream. */
async function shardedWorld(edit = () => {}) {
  const w = await world();
  w.props = await Promise.all([1, 2, 3].map((n) => block({ label: 'Seed', relationships: {}, n })));
  w.groupRoots = await Promise.all([1, 2, 3].map((n) => block({ label: 'County', relationships: {}, n })));
  w.shardEntries = w.props.map((p, i) => [
    {
      property_cid: p.cid,
      data_groups: {
        [w.schema.cid.toString()]: w.groupRoots[i].cid,
        [w.seedSchema.cid.toString()]: p.cid,
      },
    },
  ]);
  w.extraShardBlocks = [[], [], []];
  await edit(w);
  w.shards = await Promise.all(w.shardEntries.map((properties) => block({ properties })));
  const propCount = w.shardEntries.reduce((sum, entries) => sum + entries.length, 0);
  w.index = await block({ label: 'CountyIndex', properties: propCount, shards: w.shards.map((s) => s.cid), version: 1 });
  w.tables = await block({ label: 'CountyTables', county_root: w.index.cid, codec: 'zstd', tables: { address: { rows: 1, parts: [{ cid: w.partA.cid, bytes: 9, rows: 1 }] } } });
  w.routes = {
    [`${w.index.cid}?format=raw`]: () => new Response(w.index.bytes),
    [`${w.schema.cid}?format=raw`]: () => new Response(w.schema.bytes),
    [`${w.tables.cid}?format=raw`]: () => new Response(w.tables.bytes),
    [`${w.partA.cid}?format=raw`]: () => new Response(w.partA.bytes),
  };
  for (const [i, s] of w.shards.entries()) {
    const bytes = await car(s.cid, [s, w.props[i], w.groupRoots[i], ...w.extraShardBlocks[i]]);
    w.routes[`${s.cid}?format=car`] = () => new Response(bytes);
  }
  w.group = { key: 'county', cid: w.index.cid.toString(), schema: w.schema.cid.toString(), tables: w.tables.cid.toString() };
  return w;
}

test('a multi-shard archive downloads shard by shard in parallel and validates one assembled CAR', async () => {
  const w = await shardedWorld();
  const seen = [];
  const validateCar = (file) => (seen.push(file), { ok: true, report: 'CAR passed every check' });
  await verifyGroup(w.group, { ...w.deps, parallel: 2, validateCar });
  assert.equal(seen.length, 1, 'the CLI runs once, on the assembled archive');
  assert.ok(w.log.some((l) => l.includes('root block + 3 shard CARs, 2 at a time')), w.log.join('\n'));
  assert.ok(!w.fetched.includes(`${G}/ipfs/${w.index.cid}?format=car`), 'the whole archive is never requested as one stream');
  assert.ok(w.shards.every((s) => w.fetched.includes(`${G}/ipfs/${s.cid}?format=car`)), 'every shard CAR is fetched by its own CID');
  assert.ok(w.log.some((l) => l.startsWith(`archive ${w.index.cid}: CountyIndex, 3 shard(s), 3 property/properties`)), 'shape checks run on the assembled CAR: ' + w.log.join('\n'));
});

/** A group of three records in two shards, served block by block and record by record. */
async function recordWorld({ count = 3, label = 'Tax', extra = {} } = {}) {
  const w = await world();
  w.records = await Promise.all([1, 2, 3].map((n) => block({ label, relationships: {}, entities: {}, n })));
  const archive = async (records, sizes) => {
    const shards = [];
    for (let i = 0; i < records.length; i += sizes) shards.push(await block({ groups: records.slice(i, i + sizes).map((r) => r.cid) }));
    const index = await block({ label: 'DataGroupIndex', version: 2, schema: w.group.schema, count: Math.min(count, records.length), shards: shards.map((x) => x.cid), ...extra });
    for (const b of [index, ...shards]) w.routes[`${b.cid}?format=raw`] = () => new Response(b.bytes);
    return index;
  };
  const index = (w.index = await archive(w.records, 2));
  w.main = await archive(w.records.slice(0, 2), 2);
  const tables = await block({ label: 'CountyTables', county_root: index.cid, codec: 'zstd', tables: { address: { rows: 1, parts: [{ cid: w.partA.cid, bytes: 9, rows: 1 }] } } });
  w.routes[`${tables.cid}?format=raw`] = () => new Response(tables.bytes);
  for (const r of w.records) {
    const bytes = await car(r.cid, [r]);
    w.routes[`${r.cid}?format=car`] = () => new Response(bytes);
  }
  w.group = { ...w.group, key: 'tax', cid: String(index.cid), tables: String(tables.cid) };
  w.cars = [];
  const validateCar = (file) => (w.cars.push(readFileSync(file)), { ok: true, report: 'ok' });
  w.deps = { ...w.deps, manifest: { Tax: { ipfsCid: w.group.schema, type: 'dataGroup' } }, parallel: 2, byRecord: true, recordParallel: 2, recordBatch: 2, validateCar };
  w.carsFetched = () => w.fetched.filter((u) => u.endsWith('?format=car')).map((u) => u.split('/').at(-1).split('?')[0]);
  return w;
}

test('a DataGroupIndex is checked in batches of records, each a CAR of its own for the CLI', async () => {
  const w = await recordWorld();
  await verifyGroup(w.group, w.deps);
  const ids = w.records.map((r) => String(r.cid));
  assert.deepEqual(w.carsFetched().sort(), [...ids].sort(), 'every record once, never a shard or the whole archive');
  assert.equal(w.cars.length, 2);
  const seen = [];
  for (const bytes of w.cars) {
    const reader = await CarReader.fromBytes(bytes);
    const [root] = await reader.getRoots();
    const index = JSON.parse(Buffer.from((await reader.get(root)).bytes));
    assert.equal(index.schema, w.group.schema);
    const [{ '/': shard }] = index.shards;
    const { groups } = JSON.parse(Buffer.from((await reader.get(CID.parse(shard))).bytes));
    assert.equal(index.count, groups.length);
    for (const { '/': id } of groups) assert.ok(await reader.has(CID.parse(id)));
    seen.push(...groups.map((g) => g['/']));
  }
  assert.deepEqual(seen, ids);
  assert.ok(w.log.includes('checked 3/3 records'), w.log.join('\n'));
});

test('records that main holds under the same schema are not downloaded again', async () => {
  const w = await recordWorld();
  const base = { cid: String(w.main.cid), schema: w.group.schema };
  await verifyGroup({ ...w.group, base }, w.deps);
  assert.deepEqual(w.carsFetched(), [String(w.records[2].cid)]);

  const other = await recordWorld();
  await verifyGroup({ ...other.group, base: { ...base, schema: String(other.seedSchema.cid) } }, other.deps);
  assert.equal(other.carsFetched().length, 3, 'another schema: every record is checked');

  const gone = await recordWorld();
  delete gone.routes[`${gone.main.cid}?format=raw`];
  await verifyGroup({ ...gone.group, base }, gone.deps);
  assert.equal(gone.carsFetched().length, 3, 'nothing to compare with: every record is checked');
});

test('a bad DataGroupIndex fails: more records than its count, a CLI failure in a batch, a record of another group', async () => {
  const w = await recordWorld({ count: 2 });
  await assert.rejects(verifyGroup(w.group, w.deps), /more records than the count 2/);
  assert.deepEqual(w.carsFetched(), []);
  const extra = await recordWorld({ extra: { note: 1 } });
  await assert.rejects(verifyGroup(extra.group, extra.deps), /with only label, version, schema, count and shards/);
  for (const [from, to] of [['"count":3', '"count":3.0'], ['"version":2', '"version":2e0'], ['"count":3', '"count": 3']]) {
    const odd = await recordWorld();
    const bytes = new TextEncoder().encode(Buffer.from(odd.index.bytes).toString().replace(from, to));
    const cid = String((await block(bytes, raw)).cid.toV1());
    const root = CID.createV1(0x0129, CID.parse(cid).multihash).toString();
    odd.routes[`${root}?format=raw`] = () => new Response(bytes);
    await assert.rejects(verifyGroup({ ...odd.group, cid: root }, odd.deps), /not canonical dag-json/);
  }
  const bad = await recordWorld();
  let runs = 0;
  await assert.rejects(verifyGroup(bad.group, { ...bad.deps, validateCar: () => ({ ok: ++runs < 2, report: '' }) }), /elephant-cli validate failed/);
  const label = await recordWorld({ label: 'County' });
  await assert.rejects(verifyGroup(label.group, label.deps), /embedded root label is "County", expected "tax"/);
});

test('a record export that is dropped or lacks its root is asked for again, first from the same gateway', async () => {
  const w = await recordWorld();
  const id = String(w.records[1].cid);
  const other = await car(w.records[0].cid, [w.records[0]]);
  const bad = [new Response(new ReadableStream({ pull: (c) => c.error(new Error('terminated')) })), new Response(other)];
  const asked = [];
  const fetch = async (url, init) => {
    if (url.endsWith(`${id}?format=car`)) {
      asked.push(url.split('/ipfs/')[0]);
      if (bad.length) return bad.shift();
    }
    return w.fetch(url.replace(G2, G), init);
  };
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2] });
  assert.deepEqual(asked, [G, G, G2]);
});

test('a wrong root block comes from the next gateway, so the archive still downloads in parts', async () => {
  const w = await shardedWorld();
  const fetch = async (url, init) => (url === `${G}/ipfs/${w.index.cid}?format=raw` ? new Response('wrong') : w.fetch(url.replace(G2, G), init));
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2], parallel: 3 });
});

test('clients share a 429 for its longest time, but not an unusable body', async () => {
  const limited = new Map();
  const answers = ['900', '30'];
  const fetch = async () => (answers.length ? new Response('', { status: 429, headers: { 'retry-after': answers.shift() } }) : new Response('ok'));
  const make = () => gatewayClient({ limited, gateways: [G], fetch, now: () => 0, sleep: async () => { throw new Error('waits'); } });
  await Promise.allSettled([make().get('p'), make().get('p')]);
  assert.equal(limited.get(G), 900_000);
  limited.clear();
  make().reject(`${G}/ipfs/p`);
  assert.equal((await make().get('p')).res.status, 200);
});

test('a block with wrong bytes comes from the next gateway', async () => {
  const w = await world();
  const fetch = async (url, init) => (url === `${G}/ipfs/${w.schema.cid}?format=raw` ? new Response('wrong') : w.fetch(url.replace(G2, G), init));
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2] });
});

test('parallel downloads share the cooldown of a rate-limited gateway', async () => {
  const w = await shardedWorld();
  let limited = 0;
  const fetch = async (url, init) => {
    if (url.startsWith(`${G}/`) && url.endsWith('?format=car')) return limited++, new Response('', { status: 429, headers: { 'retry-after': '900' } });
    return w.fetch(url.replace(G2, G), init);
  };
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2], parallel: 2 });
  assert.equal(limited, 2, 'only the two requests that were already on their way');
});

test('a shard CAR with the wrong root moves to the next gateway', async () => {
  const w = await shardedWorld();
  const other = await block({ label: 'Seed', relationships: {}, n: 99 });
  const bad = await car(other.cid, [other]);
  const fetch = async (url, init) => (url.startsWith(G) && url.endsWith(`${w.shards[1].cid}?format=car`) ? new Response(bad) : w.fetch(url.replace(G2, G), init));
  await verifyGroup(w.group, { ...w.deps, fetch, gateways: [G, G2], parallel: 3 });
  assert.ok(w.log.some((l) => l.startsWith(`${G}/ipfs/${w.shards[1].cid}?format=car: CAR roots are [${other.cid}]`)), w.log.join('\n'));
});

test('parallel fetching off (ATLAS_FETCH_PARALLEL=1) keeps the whole-CAR download', async () => {
  const w = await world();
  await verifyGroup(w.group, { ...w.deps, parallel: 1 });
  assert.deepEqual(w.fetched.slice(0, 1), [`${G}/ipfs/${w.index.cid}?format=car`]);
});

test('a rate-limited root probe waits for the gateway instead of falling back to the single stream', async () => {
  const w = await shardedWorld();
  let limited = 2;
  const fetch = async (url, init) => (url.endsWith(`${w.index.cid}?format=raw`) && limited-- > 0 ? new Response('slow down', { status: 429, headers: { 'retry-after': '5' } }) : w.fetch(url, init));
  await verifyGroup(w.group, { ...w.deps, fetch, parallel: 3 });
  assert.ok(w.log.some((l) => l.includes('root block + 3 shard CARs')), w.log.join('\n'));
});

test('the gateway token goes only to ATLAS_GATEWAYS, never to the public defaults', async () => {
  const { withGatewayToken } = await import('../scripts/gateways.mjs');
  const seen = [];
  const base = async (url, init = {}) => (seen.push([url, init.headers?.['x-filebase-gateway-token']]), new Response('ok'));
  const f = withGatewayToken(base, { ATLAS_GATEWAYS: 'https://mine.myfilebase.com/', ATLAS_GATEWAY_TOKEN: 'secret' });
  await f('https://mine.myfilebase.com/ipfs/x?format=raw', { headers: { accept: 'application/vnd.ipld.raw' } });
  await f('https://ipfs.filebase.io/ipfs/x?format=raw');
  await f('https://mine.myfilebase.com.evil.test/ipfs/x');
  assert.deepEqual(seen.map((s) => s[1]), ['secret', undefined, undefined]);
  assert.equal(withGatewayToken(base, { ATLAS_GATEWAYS: 'https://mine.myfilebase.com' }), base, 'no token: fetch unchanged');
});

test('a group with car downloads that one file instead of exporting the DAG, and the CLI checks it', async () => {
  const w = await shardedWorld();
  const file = await car(w.index.cid, [w.index, ...w.shards, ...w.props, ...w.groupRoots]);
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  w.routes[CAR] = () => new Response(file);
  const seen = [];
  await verifyGroup({ ...w.group, car: CAR }, { ...w.deps, parallel: 4, validateCar: (f) => (seen.push(f), { ok: true, report: 'ok' }) });
  assert.equal(seen.length, 1);
  assert.deepEqual(w.fetched.filter((u) => u.includes('format=car') || u.endsWith(CAR)), [`${G}/ipfs/${CAR}`], 'only the car file is downloaded');
  assert.ok(w.log.some((l) => l.startsWith(`archive ${w.index.cid}: CountyIndex, 3 shard(s)`)), w.log.join('\n'));
});

test('a car file rooted elsewhere is rejected like a bad gateway export', async () => {
  const w = await shardedWorld();
  const other = await block({ label: 'Seed', relationships: {}, n: 7 });
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const bad = await car(other.cid, [other]);
  w.routes[CAR] = () => new Response(bad);
  await assert.rejects(verifyGroup({ ...w.group, car: CAR }, { ...w.deps, deadlineMs: 1 }));
  assert.ok(w.log.some((l) => l.startsWith(`${G}/ipfs/${CAR}: CAR roots are [${other.cid}]`)), w.log.join('\n'));
});

/** A body that sends the first `n` bytes of `bytes`, then fails like undici when a gateway drops the connection. */
const cutBody = (bytes, n) => {
  let sent = false;
  return new ReadableStream({
    async pull(c) {
      // Later, like a real cut: the bytes sent so far reach the file first.
      if (sent) return new Promise((r) => setTimeout(r, 50)).then(() => c.error(new TypeError('terminated')));
      sent = true;
      c.enqueue(new Uint8Array(bytes.subarray(0, n)));
    },
  });
};

/** A sharded world with a `car` file whose first download is cut halfway; `rest(init, file, n)` answers the retry. */
async function droppedCarWorld(rest) {
  const w = await shardedWorld();
  const file = await car(w.index.cid, [w.index, ...w.shards, ...w.props, ...w.groupRoots]);
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const n = Math.floor(file.length / 2);
  w.carRequests = [];
  const fetch = async (url, init = {}) => {
    if (!url.endsWith(`/ipfs/${CAR}`)) return w.fetch(url, init);
    w.carRequests.push({ url, range: init.headers?.range });
    return w.carRequests.length === 1 ? new Response(cutBody(file, n)) : rest(init, file, n);
  };
  return { w, file, n, CAR, fetch };
}

test('a car download dropped partway resumes with a Range request from the next gateway and appends the 206', async () => {
  const { w, file, n, CAR, fetch } = await droppedCarWorld((init, file) => {
    const from = Number(/^bytes=(\d+)-$/.exec(init.headers?.range ?? '')?.[1]);
    return new Response(file.subarray(from), { status: 206, headers: { 'content-range': `bytes ${from}-${file.length - 1}/${file.length}` } });
  });
  const seen = [];
  await verifyGroup({ ...w.group, car: CAR }, { ...w.deps, fetch, gateways: [G, G2], parallel: 4, validateCar: (f) => (seen.push(f), { ok: true, report: 'ok' }) });
  assert.deepEqual(w.carRequests, [{ url: `${G}/ipfs/${CAR}`, range: undefined }, { url: `${G2}/ipfs/${CAR}`, range: `bytes=${n}-` }]);
  assert.ok(w.log.includes(`${G}/ipfs/${CAR}: download dropped at ${n} bytes (terminated); retry 1/4, resuming from byte ${n}`), w.log.join('\n'));
  assert.ok(w.log.some((l) => l === `downloaded ${G2}/ipfs/${CAR} (${file.length} bytes, root block verified)`), w.log.join('\n'));
  assert.equal(seen.length, 1, 'the CLI ran once, on the finished file');
  assert.ok(w.log.some((l) => l.startsWith(`archive ${w.index.cid}: CountyIndex, 3 shard(s)`)), w.log.join('\n'));
});

test('a car download dropped partway starts over from byte 0 when the gateway ignores Range and answers 200', async () => {
  const { w, file, n, CAR, fetch } = await droppedCarWorld((_init, file) => new Response(file));
  await verifyGroup({ ...w.group, car: CAR }, { ...w.deps, fetch, parallel: 4 });
  assert.deepEqual(w.carRequests.map((r) => r.range), [undefined, `bytes=${n}-`]);
  assert.ok(w.log.includes(`${G}/ipfs/${CAR}: range request from byte ${n} answered with HTTP 200; downloading from byte 0`), w.log.join('\n'));
  assert.ok(w.log.some((l) => l === `downloaded ${G}/ipfs/${CAR} (${file.length} bytes, root block verified)`), 'the whole file, not the part appended twice: ' + w.log.join('\n'));
});

test('a car download that keeps dropping fails after DOWNLOAD_ATTEMPTS attempts', async () => {
  const { w, file, CAR, fetch } = await droppedCarWorld(() => new Response(cutBody(file, 1)));
  await assert.rejects(verifyGroup({ ...w.group, car: CAR }, { ...w.deps, fetch, parallel: 4 }), { message: 'terminated' });
  assert.equal(w.carRequests.length, 5);
});

test('a shard export dropped partway is retried whole, without Range', async () => {
  const w = await shardedWorld();
  const path = `${w.shards[1].cid}?format=car`;
  const bytes = new Uint8Array(await w.routes[path]().arrayBuffer());
  const inits = [];
  const fetch = async (url, init = {}) => {
    if (!url.endsWith(path)) return w.fetch(url, init);
    inits.push(init.headers);
    return inits.length === 1 ? new Response(cutBody(bytes, 10)) : w.fetch(url, init);
  };
  await verifyGroup(w.group, { ...w.deps, fetch, parallel: 3 });
  assert.equal(inits.length, 2);
  assert.ok(inits.every((h) => !h.range && h.accept === 'application/vnd.ipld.car'), JSON.stringify(inits));
  assert.ok(w.log.includes(`${G}/ipfs/${path}: download dropped at 10 bytes (terminated); retry 1/4 from byte 0`), w.log.join('\n'));
  assert.ok(w.log.some((l) => l.includes('root block + 3 shard CARs')), w.log.join('\n'));
});

test('an outdated group schema fails immediately before downloading the CAR', async () => {
  const w = await world();
  const newer = await block(new TextEncoder().encode(JSON.stringify({ ...SCHEMA_DOC, description: 'v2' })), raw);
  const manifest = { ...w.manifest, County: { ipfsCid: newer.cid.toString(), type: 'dataGroup' } };
  await assert.rejects(
    verifyGroup(w.group, { ...w.deps, manifest }),
    (e) => e.message.includes(`group county: schema ${w.schema.cid} is outdated; latest lexicon manifest requires ${newer.cid} (County)`),
  );
  assert.deepEqual(w.fetched, [], 'fails fast without downloading any gateway blocks');
});

test('a group using the latest schema of another dataGroup reports the wrong-group mismatch', async () => {
  const w = await world();
  const pmSchema = await block(new TextEncoder().encode(JSON.stringify({ title: 'Property Management', type: 'object', properties: { label: { type: 'string' }, relationships: { type: 'object' } } })), raw);
  const manifest = { ...w.manifest, Property_Management: { ipfsCid: pmSchema.cid.toString(), type: 'dataGroup' } };
  await assert.rejects(
    verifyGroup({ ...w.group, key: 'county', schema: pmSchema.cid.toString() }, { ...w.deps, manifest }),
    (e) => e.message.includes(`group county: schema ${pmSchema.cid} belongs to Property_Management rather than County (${w.schema.cid})`),
  );
  assert.deepEqual(w.fetched, []);
});

test('Seed is rejected as a top-level registry group key and unknown group keys are rejected', async () => {
  const w = await world();
  await assert.rejects(
    verifyGroup({ ...w.group, key: 'seed', schema: w.seedSchema.cid.toString() }, w.deps),
    /Seed cannot be registered as a top-level group/,
  );
  await assert.rejects(
    verifyGroup({ ...w.group, key: 'unknown_group' }, w.deps),
    (e) => e.message.includes('group unknown_group: no matching dataGroup in latest lexicon manifest'),
  );
  assert.deepEqual(w.fetched, []);
});

test('an outdated Seed schema embedded in property 1 or shard 1 is rejected even when property 0 is current', async () => {
  const staleSeed = await block(new TextEncoder().encode('{"title":"Seed","old":true}'), raw);

  // Stale Seed in property 1 of shard 0
  const wProp1 = await shardedWorld(async (w) => {
    const p1 = await block({ label: 'Seed', relationships: {}, n: 10 });
    const g1 = await block({ label: 'County', relationships: {}, n: 10 });
    w.extraShardBlocks[0].push(p1, g1);
    w.shardEntries[0].push({
      property_cid: p1.cid,
      data_groups: { [w.schema.cid.toString()]: g1.cid, [staleSeed.cid.toString()]: p1.cid },
    });
  });
  await assert.rejects(
    verifyGroup(wProp1.group, { ...wProp1.deps, parallel: 3 }),
    (e) => e.message.includes(`archive ${wProp1.index.cid} shard 0 property 1: data_groups carries disallowed schema CID(s) [${staleSeed.cid} (outdated)]`),
  );

  // Stale Seed in shard 1 property 0
  const wShard1 = await shardedWorld((w) => {
    w.shardEntries[1][0].data_groups = {
      [w.schema.cid.toString()]: w.groupRoots[1].cid,
      [staleSeed.cid.toString()]: w.props[1].cid,
    };
  });
  await assert.rejects(
    verifyGroup(wShard1.group, { ...wShard1.deps, parallel: 3 }),
    (e) => e.message.includes(`archive ${wShard1.index.cid} shard 1 property 0: data_groups carries disallowed schema CID(s) [${staleSeed.cid} (outdated)]`),
  );
});

test('an unrelated current data-group schema embedded inside a county CAR is rejected', async () => {
  const taxSchema = await block(new TextEncoder().encode(JSON.stringify({ title: 'Tax', type: 'object', properties: { label: { type: 'string' }, relationships: { type: 'object' } } })), raw);
  const w = await world(async (w) => {
    const taxRoot = await block({ label: 'Tax', relationships: {} });
    w.extraBlocks = [taxRoot];
    w.dataGroups = {
      [w.schema.cid.toString()]: w.groupRoot.cid,
      [w.seedSchema.cid.toString()]: w.property.cid,
      [taxSchema.cid.toString()]: taxRoot.cid,
    };
    w.manifest = {
      County: { ipfsCid: w.schema.cid.toString(), type: 'dataGroup' },
      Seed: { ipfsCid: w.seedSchema.cid.toString(), type: 'dataGroup' },
      Tax: { ipfsCid: taxSchema.cid.toString(), type: 'dataGroup' },
    };
  });
  await assert.rejects(
    verifyGroup(w.group, w.deps),
    (e) => e.message.includes(`${taxSchema.cid} (unexpected group Tax)`),
  );
});

test('an embedded group root with a mismatched label (including interior property) is rejected', async () => {
  const w = await world((w) => {
    w.dataGroups = {
      [w.schema.cid.toString()]: w.property.cid, // label is "Seed", not "County"
      [w.seedSchema.cid.toString()]: w.property.cid,
    };
  });
  await assert.rejects(
    verifyGroup(w.group, w.deps),
    (e) => e.message.includes('embedded root label is "Seed", expected "county"'),
  );

  // Interior property (index 1 of 3 in shard 0) with mismatched label is caught even on large archives
  const wInterior = await shardedWorld(async (w) => {
    const p1 = await block({ label: 'Seed', relationships: {}, n: 101 });
    const badGroup1 = await block({ label: 'Tax', relationships: {}, n: 101 });
    const p2 = await block({ label: 'Seed', relationships: {}, n: 102 });
    const g2 = await block({ label: 'County', relationships: {}, n: 102 });
    w.extraShardBlocks[0].push(p1, badGroup1, p2, g2);
    w.shardEntries[0].push(
      { property_cid: p1.cid, data_groups: { [w.schema.cid.toString()]: badGroup1.cid, [w.seedSchema.cid.toString()]: p1.cid } },
      { property_cid: p2.cid, data_groups: { [w.schema.cid.toString()]: g2.cid, [w.seedSchema.cid.toString()]: p2.cid } },
    );
  });
  await assert.rejects(
    verifyGroup(wInterior.group, { ...wInterior.deps, parallel: 3 }),
    (e) => e.message.includes('shard 0 property 1') && e.message.includes('embedded root label is "Tax", expected "county"'),
  );
});

test('a property missing Seed in data_groups or whose Seed target disagrees with property_cid is rejected', async () => {
  const wMissingSeed = await world((w) => {
    w.dataGroups = { [w.schema.cid.toString()]: w.groupRoot.cid };
  });
  await assert.rejects(
    verifyGroup(wMissingSeed.group, wMissingSeed.deps),
    (e) => e.message.includes(`data_groups is missing current Seed schema ${wMissingSeed.seedSchema.cid}`),
  );

  const wMismatchSeed = await world(async (w) => {
    const otherSeed = await block({ label: 'Seed', relationships: {}, other: true });
    w.extraBlocks = [otherSeed];
    w.dataGroups = {
      [w.schema.cid.toString()]: w.groupRoot.cid,
      [w.seedSchema.cid.toString()]: otherSeed.cid,
    };
  });
  await assert.rejects(
    verifyGroup(wMismatchSeed.group, wMismatchSeed.deps),
    (e) => e.message.includes(`does not match property_cid (${wMismatchSeed.property.cid})`),
  );
});

test('a Seedless Mortgage entry keyed by group_cid passes: one Mortgage group equal to group_cid, no Seed', async () => {
  const seedless = async (edit = () => {}) => {
    const made = await world(async (w) => {
      w.schema = await block(new TextEncoder().encode(JSON.stringify({ ...SCHEMA_DOC, title: 'Mortgage' })), raw);
      w.groupRoot = await block({ label: 'Mortgage', relationships: {} });
      w.manifest = {
        Mortgage: { ipfsCid: w.schema.cid.toString(), type: 'dataGroup' },
        Seed: { ipfsCid: w.seedSchema.cid.toString(), type: 'dataGroup' },
      };
      w.entry = { group_cid: w.groupRoot.cid, data_groups: { [w.schema.cid.toString()]: w.groupRoot.cid } };
      await edit(w);
    });
    made.routes[`${made.index.cid}?format=raw`] = () => new Response(made.index.bytes);
    return made;
  };
  const w = await seedless();
  await verifyGroup({ ...w.group, key: 'mortgage' }, w.deps);
  await verifyGroup({ ...w.group, key: 'mortgage' }, { ...w.deps, requireLatest: false });

  // A Seed beside the Mortgage group, or a group_cid the Mortgage link disagrees with, fails.
  const withSeed = await seedless((w) => {
    w.entry.data_groups[w.seedSchema.cid.toString()] = w.property.cid;
  });
  await assert.rejects(verifyGroup({ ...withSeed.group, key: 'mortgage' }, withSeed.deps), /exactly one data group/);
  const mismatch = await seedless(async (w) => {
    const other = await block({ label: 'Mortgage', relationships: {}, other: true });
    w.extraBlocks = [other];
    w.entry.group_cid = other.cid;
  });
  await assert.rejects(verifyGroup({ ...mismatch.group, key: 'mortgage' }, mismatch.deps), /does not match group_cid/);
});

test('a standalone County entry needs no Seed', async () => {
  const w = await world((w) => {
    w.entry = { group_cid: w.groupRoot.cid, data_groups: { [w.schema.cid.toString()]: w.groupRoot.cid } };
  });
  await verifyGroup(w.group, w.deps);
  await verifyGroup(w.group, { ...w.deps, requireLatest: false });
});

test('DataGroupIndex binds every record to one schema and verifies the count without Seed', async () => {
  const make = (overrides, label = 'County') => world(async (w) => {
    w.v2 = overrides;
    w.manifest = { County: { ipfsCid: w.schema.cid.toString(), type: 'dataGroup' } };
    w.groupRoot = await block({ label, relationships: {}, entities: {} });
  });
  const good = await make({});
  await verifyGroup(good.group, good.deps);
  for (const [overrides, label, error] of [
    [{ schema: good.seedSchema.cid.toString() }, 'County', /schema/],
    [{ count: 2 }, 'County', /count/],
    [{ version: 1 }, 'County', /version/],
    [{}, 'Mortgage', /embedded root label/],
  ]) {
    const bad = await make(overrides, label);
    await assert.rejects(verifyGroup(bad.group, bad.deps), error);
  }
});

test('manifest matching normalizes trailing underscores and spaces (e.g. HOA_ <-> hoa)', async () => {
  assert.equal(normalizeGroupName('HOA_'), 'hoa');
  assert.equal(normalizeGroupName('HOA '), 'hoa');
  assert.equal(normalizeGroupName('Property_Improvement'), 'property_improvement');
  const w = await world(async (w) => {
    w.schema = await block(new TextEncoder().encode(JSON.stringify({ ...SCHEMA_DOC, title: 'HOA ' })), raw);
    w.groupRoot = await block({ label: 'HOA ', relationships: {} });
    w.manifest = {
      HOA_: { ipfsCid: w.schema.cid.toString(), type: 'dataGroup' },
      Seed: { ipfsCid: w.seedSchema.cid.toString(), type: 'dataGroup' },
    };
  });
  await verifyGroup({ ...w.group, key: 'hoa' }, w.deps);
  assert.equal(latestDataGroups(w.manifest).byName.get('hoa')?.cid, w.schema.cid.toString());
});

test('car/tables-only backfills on published archives and --all skip latest-schema enforcement while unindexed/new archives enforce it', async () => {
  const basePages = [
    { path: 'counties/GA/cobb.json', page: { groups: { county: { cid: 'cid-a', schema: 'sch-old', tables: 'tbl-a' } } } },
  ];
  const publishedSet = new Set(['counties/GA/cobb.json:county:cid-a:sch-old']);
  const wasPublished = (t) => publishedSet.has(`${t.path}:${t.key}:${t.cid}:${t.schema}`);

  // Already published in index.json -> car/tables-only backfill skips latest-schema check
  assert.equal(requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-a', schema: 'sch-old', tables: 'tbl-a', car: 'car-1' }, basePages, { wasPublished }), false);
  assert.equal(requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-a', schema: 'sch-old', tables: 'tbl-b' }, basePages, { wasPublished }), false);
  // Present on base page but NOT yet published in index.json -> tables/car correction MUST still require latest schema
  assert.equal(
    requiresLatestSchema(
      { path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-a', schema: 'sch-old', tables: 'tbl-b' },
      basePages,
      { wasPublished: () => false },
    ),
    true,
  );
  assert.equal(requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-b', schema: 'sch-old', tables: 'tbl-b' }, basePages, { wasPublished }), true);
  assert.equal(requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'property_improvement', cid: 'cid-c', schema: 'sch-old', tables: 'tbl-c' }, basePages, { wasPublished }), true);
  assert.equal(requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-b', schema: 'sch-old', tables: 'tbl-b' }, null, { all: true }), false);
  assert.throws(
    () => requiresLatestSchema({ path: 'counties/GA/cobb.json', key: 'county', cid: 'cid-b', schema: 'sch-old', tables: 'tbl-b' }, null),
    /origin\/main baseline is unavailable/,
  );

  // When requireLatest is false, an older archive passes without fetching the manifest
  const w = await world();
  await verifyGroup(w.group, { ...w.deps, manifest: undefined, requireLatest: false });
});

test('fetchSchemaManifest retries transient 502/429 and dropped-body errors, rejects invalid CIDs/collisions', async () => {
  const validCid1 = (await block(new TextEncoder().encode('1'), raw)).cid.toString();
  const validCid2 = (await block(new TextEncoder().encode('2'), raw)).cid.toString();
  const seedCid = (await block(new TextEncoder().encode('seed'), raw)).cid.toString();
  const sleeps = [];
  let calls = 0;

  const ok = await fetchSchemaManifest('https://lexicon.test/api/manifest', {
    sleepFn: async (ms) => sleeps.push(ms),
    fetchFn: async () => {
      calls++;
      if (calls === 1) return new Response('err', { status: 502 });
      if (calls === 2) return new Response('slow', { status: 429, headers: { 'retry-after': '2' } });
      if (calls === 3) {
        return {
          ok: true,
          status: 200,
          headers: new Headers(),
          text: async () => {
            throw new TypeError('terminated');
          },
        };
      }
      return new Response(
        JSON.stringify({
          County: { ipfsCid: validCid1, type: 'dataGroup' },
          Seed: { ipfsCid: seedCid, type: 'dataGroup' },
        }),
        { status: 200 },
      );
    },
  });
  assert.equal(ok.County.ipfsCid, validCid1);
  assert.deepEqual(sleeps, [1_000, 2_000, 4_000]);

  // 400 does not retry
  let badCalls = 0;
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      sleepFn: async () => {},
      fetchFn: async () => (badCalls++, new Response('bad', { status: 400 })),
    }),
    /HTTP 400/,
  );
  assert.equal(badCalls, 1);

  // Invalid JSON, empty {}, invalid CID, no dataGroup entries, and normalized-key collisions fail
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () => new Response('not-json', { status: 200 }),
    }),
    /invalid JSON/,
  );
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () => new Response('{}', { status: 200 }),
    }),
    /invalid entry shape/,
  );
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () => new Response('{"County":{"ipfsCid":"not-a-cid","type":"dataGroup"}}', { status: 200 }),
    }),
    /invalid entry shape/,
  );
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () => new Response(JSON.stringify({ property: { ipfsCid: validCid1, type: 'class' } }), { status: 200 }),
    }),
    /contains no dataGroup entries/,
  );
  await assert.doesNotReject(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () => new Response(JSON.stringify({ County: { ipfsCid: validCid1, type: 'dataGroup' } }), { status: 200 }),
    }),
  );
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () =>
        new Response(
          JSON.stringify({
            HOA_: { ipfsCid: validCid1, type: 'dataGroup' },
            'HOA ': { ipfsCid: validCid2, type: 'dataGroup' },
            Seed: { ipfsCid: seedCid, type: 'dataGroup' },
          }),
          { status: 200 },
        ),
    }),
    /conflicting dataGroup entries/,
  );
  await assert.rejects(
    fetchSchemaManifest('https://lexicon.test/api/manifest', {
      fetchFn: async () =>
        new Response(
          JSON.stringify({
            County: { ipfsCid: seedCid, type: 'dataGroup' },
            Seed: { ipfsCid: seedCid, type: 'dataGroup' },
          }),
          { status: 200 },
        ),
    }),
    /maps non-Seed dataGroup "County" to Seed CID/,
  );
});

test('requiresLatestSchema allows rollbacks only when {cid, schema} was published in index.json history (never merged-but-unindexed pages)', () => {
  const repo = mkdtempSync(join(tmpdir(), 'atlas-rollback-'));
  const g = (...args) =>
    execFileSync('git', ['-C', repo, ...args], {
      encoding: 'utf8',
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: 'Test',
        GIT_AUTHOR_EMAIL: 'test@example.com',
        GIT_COMMITTER_NAME: 'Test',
        GIT_COMMITTER_EMAIL: 'test@example.com',
      },
    });
  try {
    g('init', '-b', 'main');
    mkdirSync(join(repo, 'counties/TX'), { recursive: true });
    const path = 'counties/TX/bexar.json';

    // Commit 1: Bexar county published in both county page and index.json
    writeFileSync(
      join(repo, path),
      JSON.stringify({
        county: 'bexar',
        state: 'TX',
        fips: '48029',
        groups: { county: { cid: 'bafyPUB1', schema: 'bafkreiOLD', tables: 'bafyT1' } },
      }),
    );
    writeFileSync(
      join(repo, 'index.json'),
      JSON.stringify({
        version: 1,
        counties: [
          {
            county: 'bexar',
            state: 'TX',
            fips: '48029',
            groups: { county: { cid: 'bafyPUB1', schema: 'bafkreiOLD', tables: 'bafyT1' } },
          },
        ],
      }),
    );
    g('add', '.');
    g('commit', '-m', 'publish bexar v1');

    // Commit 2: Merged PR updates bexar page to an unindexed archive (transfer later fails, so index.json NEVER lists it)
    writeFileSync(
      join(repo, path),
      JSON.stringify({
        county: 'bexar',
        state: 'TX',
        fips: '48029',
        groups: { county: { cid: 'bafyUNINDEXED', schema: 'bafkreiOLD', tables: 'bafyT2' } },
      }),
    );
    g('add', '.');
    g('commit', '-m', 'merge unindexed bexar PR');

    // Commit 3: Supersede with v2 published in both page and index.json
    writeFileSync(
      join(repo, path),
      JSON.stringify({
        county: 'bexar',
        state: 'TX',
        fips: '48029',
        groups: { county: { cid: 'bafyPUB2', schema: 'bafkreiNEW', tables: 'bafyT3' } },
      }),
    );
    writeFileSync(
      join(repo, 'index.json'),
      JSON.stringify({
        version: 1,
        counties: [
          {
            county: 'bexar',
            state: 'TX',
            fips: '48029',
            groups: { county: { cid: 'bafyPUB2', schema: 'bafkreiNEW', tables: 'bafyT3' } },
          },
        ],
      }),
    );
    g('add', '.');
    g('commit', '-m', 'publish bexar v2');

    const basePages = [
      {
        path,
        page: {
          groups: { county: { cid: 'bafyPUB2', schema: 'bafkreiNEW', tables: 'bafyT3' } },
        },
      },
    ];

    // Genuinely published rollback (present in index.json commit 1) -> allowed without latest schema
    assert.equal(
      wasPublishedInIndex(repo, { path, key: 'county', cid: 'bafyPUB1', schema: 'bafkreiOLD' }, 'main'),
      true,
    );
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyPUB1', schema: 'bafkreiOLD', tables: 'bafyT1' },
        basePages,
        { root: repo, base: 'main' },
      ),
      false,
    );

    // Merged-but-never-indexed archive (in counties/TX/bexar.json commit 2, never in index.json) -> MUST require latest schema
    assert.equal(
      wasPublishedInIndex(repo, { path, key: 'county', cid: 'bafyUNINDEXED', schema: 'bafkreiOLD' }, 'main'),
      false,
    );
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyUNINDEXED', schema: 'bafkreiOLD', tables: 'bafyT2' },
        basePages,
        { root: repo, base: 'main' },
      ),
      true,
    );

    // Pending-transfer archive on base page (never reached index.json yet) with a tables/car correction -> MUST require latest schema
    const pendingBasePages = [
      {
        path,
        page: {
          groups: { county: { cid: 'bafyUNINDEXED', schema: 'bafkreiOLD', tables: 'bafyT2' } },
        },
      },
    ];
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyUNINDEXED', schema: 'bafkreiOLD', tables: 'bafyT2_FIXED', car: 'bafyCAR' },
        pendingBasePages,
        { root: repo, base: 'main' },
      ),
      true,
    );

    // Published CID paired with tampered schema -> MUST require latest schema
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyPUB1', schema: 'bafkreiTAMPERED', tables: 'bafyT1' },
        basePages,
        { root: repo, base: 'main' },
      ),
      true,
    );

    // Published CID reused under a different group key -> MUST require latest schema
    assert.equal(
      requiresLatestSchema(
        { path, key: 'property_improvement', cid: 'bafyPUB1', schema: 'bafkreiOLD', tables: 'bafyT1' },
        basePages,
        { root: repo, base: 'main' },
      ),
      true,
    );

    // Publication landing on origin/main AFTER the PR branch point: publicationBaseRef resolves origin/main
    // so a tables-only backfill from the earlier branch retains its published-archive exemption.
    const branchPointSha = g('rev-parse', 'HEAD~2').trim(); // Commit 1: before v2
    const mergeCommitSha = g('rev-parse', 'HEAD~1').trim(); // Commit 2: page merged, not yet indexed
    g('update-ref', 'refs/remotes/origin/main', g('rev-parse', 'HEAD').trim());
    // At branchPointSha v2 wasn't indexed yet, while at origin/main (resolved via publicationBaseRef) v2 IS indexed
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyPUB2', schema: 'bafkreiNEW', tables: 'bafyT3_BACKFILL' },
        basePages,
        { root: repo, base: branchPointSha },
      ),
      true,
    );
    const resolvedPublishBase = publicationBaseRef(repo, branchPointSha);
    assert.equal(resolvedPublishBase, g('rev-parse', 'origin/main').trim());
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyPUB2', schema: 'bafkreiNEW', tables: 'bafyT3_BACKFILL' },
        basePages,
        { root: repo, base: resolvedPublishBase },
      ),
      false,
    );
    // Meanwhile an archive that was ONLY merged at mergeCommitSha and never indexed stays non-exempt even against origin/main
    assert.equal(
      requiresLatestSchema(
        { path, key: 'county', cid: 'bafyUNINDEXED', schema: 'bafkreiOLD', tables: 'bafyT2_FIXED' },
        pendingBasePages,
        { root: repo, base: publicationBaseRef(repo, mergeCommitSha) },
      ),
      true,
    );
  } finally {
    rmSync(repo, { recursive: true, force: true });
  }
});
