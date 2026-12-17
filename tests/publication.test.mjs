import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { CarReader } from '@ipld/car';
import * as dagJson from '@ipld/dag-json';
import * as dagPb from '@ipld/dag-pb';
import * as raw from 'multiformats/codecs/raw';
import { pinStatus, pinnedBuckets, poll, token } from '../scripts/filebase.mjs';
import { buildEntries, claimOrder, holdBack, holdConflicts, latestPublished, pool, publishedGroup } from '../scripts/lib.mjs';
import { leftOutSummary, pinLookup, publishable, pushToMain, requireMainIndex } from '../scripts/publish-index.mjs';
import { openIssues, pendingIssues, revertedIssue, withdraw } from '../scripts/withdraw.mjs';
import { DEFAULT_GATEWAYS, fetchFromAny, gatewayList, redactGateways } from '../scripts/gateways.mjs';
import { KeySet, TransferFailed, carKey, inChild, outage, planGroups, planTransfers, runTransfers, settleHolds, transferArchive, transferArchiveFromCar, transferArchiveViaS3, transferOne, transferTables, transferTablesViaS3 } from '../scripts/transfer-roots.mjs';
import { s3Client } from '../scripts/s3.mjs';
import { validateCar } from '../scripts/verify-roots.mjs';
import { CID_A, CID_B, CID_C, CID_D, block, car, fakeS3, group, page, registry } from './helpers.mjs';

const at = (path, page) => ({ path, page });
const LEE = 'counties/FL/lee.json';

const FULTON = 'counties/GA/fulton.json';
const fulton = (groups = { county: group({ cid: CID_C, tables: CID_D }) }) => page({ state: 'GA', county: 'fulton', fips: '13121', groups });
const indexOf = (...pages) => ({ version: 1, generated_from: 'x', counties: buildEntries(pages.map((page) => ({ page })), () => undefined) });
const cids = ({ targets }) => targets.map((t) => t.cid);
const heldGroup = (path, p, key) => ({ path, county: `${p.state}/${p.county}`, key, kind: 'withdrawn', cid: p.groups[key].cid, tables: p.groups[key].tables, root: p.groups[key].cid, reason: 'x' });
const holds = ({ held }) => held.map((h) => `${h.kind} ${h.county} ${h.key}`);

test('a new page transfers its archive and tables roots, archive first', () => {
  assert.deepEqual(planTransfers([at(LEE, page())], null).targets, [
    { county: 'FL/lee', key: 'county.cid', kind: 'archive', cid: CID_A, path: LEE, group: 'county', owed: true, inScope: true },
    { county: 'FL/lee', key: 'county.tables', kind: 'tables', cid: CID_B, countyRoot: CID_A, path: LEE, group: 'county', owed: true, inScope: true },
  ]);
});

test('a superseded cid transfers only what is new; an unchanged page and a removed group transfer nothing', () => {
  const index = indexOf(page());
  assert.deepEqual(planTransfers([at(LEE, page())], index).targets, []);
  assert.deepEqual(planTransfers([at(LEE, page({ groups: {} }))], index).targets, []);
  assert.deepEqual(cids(planTransfers([at(LEE, page({ groups: { county: group({ cid: CID_C }) } }))], index)), [CID_C]);
});

test('a run transfers every root index.json does not list, whichever merge published it', () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  // lee is indexed; fulton merged earlier but its own run never finished.
  assert.deepEqual(cids(planTransfers(pages, indexOf(page()))), [CID_C, CID_D]);
  assert.deepEqual(cids(planTransfers(pages, null)), [CID_A, CID_B, CID_C, CID_D]);
  assert.deepEqual(cids(planTransfers(pages, indexOf(page(), fulton()))), []);
  assert.deepEqual(cids(planTransfers(pages, indexOf(page(), fulton()), { all: true })), [CID_A, CID_B, CID_C, CID_D]);
});

test('a run for one county transfers all of it again, and what the others are owed without ever blaming them', () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  // The dispatched run replaced fulton's own run in the queue, so it has to publish fulton too.
  const plan = planTransfers(pages, indexOf(page()), { only: 'FL/lee' });
  assert.deepEqual(plan.targets.map((t) => `${t.cid} ${t.inScope}`), [`${CID_A} true`, `${CID_B} true`, `${CID_C} false`, `${CID_D} false`]);
  assert.deepEqual(holds(plan), []);
  assert.deepEqual(cids(planTransfers(pages, indexOf(page(), fulton()), { only: 'FL/lee' })), [CID_A, CID_B]);
});

test('a root two groups claim goes to the one that had it first; the later claim is withdrawn and never transferred', () => {
  const pages = [at(LEE, page()), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  // lee is published with CID_A; fulton merged claiming the same archive root.
  const plan = planTransfers(pages, indexOf(page()));
  assert.deepEqual(cids(plan), []);
  assert.deepEqual(holds(plan), ['withdrawn GA/fulton county']);
  assert.equal(plan.held[0].root, CID_A);
  // Neither is indexed yet: the group that got the root first keeps it, whichever run gets there.
  const leeFirst = planTransfers(pages, null, { claimed: (path) => (path === LEE ? 10 : 11) });
  assert.deepEqual(holds(leeFirst), ['withdrawn GA/fulton county']);
  assert.deepEqual(cids(leeFirst), [CID_A, CID_B]);
  assert.deepEqual(holds(planTransfers(pages, null, { claimed: (path) => (path === LEE ? 11 : 10) })), ['withdrawn FL/lee county']);
  // A run for lee only still withdraws fulton's claim: left on main it breaks every pull request's check.
  assert.deepEqual(holds(planTransfers(pages, indexOf(page()), { only: 'FL/lee' })), ['withdrawn GA/fulton county']);
});

test('two groups may exchange roots: each gives up what the other takes', () => {
  // A fix for archives assigned to the wrong counties: lee A->C, fulton C->A (tables kept).
  const before = [page(), fulton({ county: group({ cid: CID_C, tables: CID_D }) })];
  const pages = [at(LEE, page({ groups: { county: group({ cid: CID_C }) } })), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  const plan = planTransfers(pages, indexOf(...before), { claimed: () => 5 });
  assert.deepEqual(holds(plan), []);
  // If one side of the exchange is withdrawn, the other cannot stand either.
  const half = holdConflicts(pages, indexOf(...before), [{ ...heldGroup(LEE, pages[0].page, 'county') }]);
  assert.deepEqual(holds({ held: half }), ['withdrawn FL/lee county', 'withdrawn GA/fulton county']);
});

test('a group that loses one root does not win another: the group after it keeps its own', () => {
  // Unpublished claims in merge order: a{X,T1}, b{X,Z}, c{Q,Z}. b loses X to a, so Z is c's.
  const [X, T1, Z, Q] = [CID_A, CID_B, CID_C, CID_D];
  const county = (name, cid, tables) => at(`counties/FL/${name}.json`, page({ county: name, groups: { county: group({ cid, tables }) } }));
  const pages = [county('a', X, T1), county('b', X, Z), county('c', Q, Z)];
  const order = { 'counties/FL/a.json': 1, 'counties/FL/b.json': 2, 'counties/FL/c.json': 3 };
  const plan = planTransfers(pages, null, { claimed: (path) => order[path] });
  assert.deepEqual(holds(plan), ['withdrawn FL/b county']);
  assert.deepEqual(cids(plan), [X, T1, Q, Z]);
});

test('two groups of one page that claim a root are ordered too: the first keeps it', () => {
  const both = page({ groups: { county: group(), hoa: group({ tables: CID_D }) } }); // both claim CID_A
  const plan = planTransfers([at(LEE, both)], null, { claimed: (_path, key) => (key === 'hoa' ? 1 : 2) });
  assert.deepEqual(holds(plan), ['withdrawn FL/lee county']);
  assert.deepEqual(cids(plan), [CID_A, CID_D]);
});

test('a page with a held group also gets its published fips back', () => {
  const changed = page({ fips: '99999', groups: { county: group({ cid: CID_C }) } });
  const [lee] = holdBack([at(LEE, changed)], [{ path: LEE, key: 'county' }], publishedGroup(indexOf(page())));
  assert.equal(lee.page.fips, '12071');
  const [fresh] = holdBack([at(FULTON, fulton())], [{ path: FULTON, key: 'county' }], publishedGroup(indexOf(page())));
  assert.equal(fresh.page.fips, '13121', 'a page the index does not know keeps its own');
  // Another group of the page is being published with the corrected fips: it stands.
  const two = page({ fips: '99999', groups: { county: group({ cid: CID_C }), hoa: group({ cid: CID_D, tables: CID_C }) } });
  assert.equal(holdBack([at(LEE, two)], [{ path: LEE, key: 'county' }], publishedGroup(indexOf(page())))[0].page.fips, '99999');
});

test('held groups go back to what was published: out of the index, and off the page', () => {
  const superseded = page({ groups: { county: group({ cid: CID_C }), hoa: group({ cid: CID_D, tables: CID_C }) } });
  const pages = [at(LEE, superseded), at(FULTON, fulton())];
  const published = publishedGroup(indexOf(page()));
  const held = [{ path: LEE, key: 'county' }, { path: FULTON, key: 'county' }];
  const [lee, ful] = holdBack(pages, held, published);
  assert.deepEqual(lee.page.groups, { county: { cid: CID_A, schema: group().schema, tables: CID_B }, hoa: superseded.groups.hoa }, 'the failed group is the published one again; the other group stays');
  assert.deepEqual(ful.page.groups, {}, 'a group that was never published is dropped');
  assert.deepEqual(buildEntries(holdBack(pages, held, published), () => undefined).map((e) => `${e.state}/${e.county} ${Object.keys(e.groups)}`), ['FL/lee county,hoa']);
  assert.equal(pages[0].page.groups.county.cid, CID_C, 'the input is not modified');
});

test('a root freed by a superseding publication is not handed to another group while that publication can still fail', () => {
  // lee is published with CID_A. One merge supersedes lee (CID_C), a later one gives the freed CID_A to fulton.
  const lee = page({ groups: { county: group({ cid: CID_C, tables: CID_B }) } });
  const pages = [at(LEE, lee), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  const index = indexOf(page());
  const claimed = (path) => (path === LEE ? 1 : 2);
  assert.deepEqual(holds(planTransfers(pages, index, { claimed })), [], 'on main each root is used once, and lee lets go of CID_A first: nothing to hold');
  const rootsIn = (held) => buildEntries(holdBack(pages, held, publishedGroup(index)), () => undefined).flatMap((e) => Object.values(e.groups).map((g) => g.cid));
  // The supersede is withdrawn: lee is CID_A again for good, so fulton's claim goes too.
  const gone = holdConflicts(pages, index, [{ path: LEE, key: 'county', kind: 'withdrawn' }], { claimed });
  assert.deepEqual(holds({ held: gone.slice(1) }), ['withdrawn GA/fulton county']);
  assert.deepEqual(rootsIn(gone), [CID_A], 'the index lists the root once');
  // The supersede only failed for now: fulton waits for the next run.
  const waiting = holdConflicts(pages, index, [{ path: LEE, key: 'county', kind: 'deferred' }], { claimed });
  assert.deepEqual(holds({ held: waiting.slice(1) }), ['deferred GA/fulton county']);
  assert.deepEqual(rootsIn(waiting), [CID_A]);
});

test('a claim that only waits is withdrawn once the root goes back to its holder for good, so main never keeps the duplicate', () => {
  const lee = page({ groups: { county: group({ cid: CID_C, tables: CID_B }) } });
  const fultonPage = fulton({ county: group({ cid: CID_A, tables: CID_D }) });
  const pages = [at(LEE, lee), at(FULTON, fultonPage)];
  // lee's supersede was withdrawn back to CID_A; fulton's own transfer had merely been deferred.
  const held = [{ path: LEE, key: 'county', kind: 'withdrawn' }, { ...heldGroup(FULTON, fultonPage, 'county'), kind: 'deferred', reason: 'dag/import: HTTP 500' }];
  holdConflicts(pages, indexOf(page()), held);
  assert.equal(held.length, 2);
  assert.equal(held[1].kind, 'withdrawn');
  assert.match(held[1].reason, /^dag\/import: HTTP 500; and root .* is also held by counties\/FL\/lee\.json group county/);
  // A wait behind an earlier claim that itself only waits stays a wait.
  const rivals = [at(LEE, page()), at(FULTON, fultonPage)];
  const waits = holdConflicts(rivals, null, [{ ...heldGroup(LEE, page(), 'county'), kind: 'deferred' }], { claimed: (path) => (path === LEE ? 1 : 2) });
  assert.deepEqual(holds({ held: waits }), ['deferred FL/lee county', 'deferred GA/fulton county']);
});

test('pool starts nothing after a failure, aborts the signal its running jobs were given, and rejects with the first error', async () => {
  const started = [];
  const fails = async () => {
    started.push('fails');
    await new Promise((r) => setTimeout(r, 5));
    throw new Error('first');
  };
  // A job in a long request: it ends only when the signal the pool gave it is aborted.
  const longRequest = (signal) => {
    started.push('long');
    return new Promise((_, reject) => signal.addEventListener('abort', () => reject(new Error('aborted'))));
  };
  const never = async () => started.push('never');
  await assert.rejects(pool([fails, longRequest, never, never], 2), /first/);
  assert.deepEqual(started, ['fails', 'long']);
});

test('a part that fails aborts the requests of the parts still in flight', async () => {
  const partA = await block(new TextEncoder().encode('a'), raw);
  const partB = await block(new TextEncoder().encode('b'), raw);
  const index = await block({ label: 'CountyIndex', shards: [] });
  const tables = await block({ label: 'CountyTables', county_root: index.cid, tables: { address: { parts: [{ cid: partA.cid }, { cid: partB.cid }] } } });
  let aborted = false;
  const fetch = async (url, { signal } = {}) => {
    if (url.endsWith(`${tables.cid}?format=raw`)) return new Response(tables.bytes);
    // Part 1 is a request that would run for an hour; part 0 is not served at all.
    if (url.includes('/parts/1/')) return new Promise((_, reject) => signal.addEventListener('abort', () => reject(((aborted = true), signal.reason))));
    return new Response('no', { status: 404 });
  };
  let t = 0;
  const deps = { fetch, rpc: async () => [], gateways: ['https://gw.test'], deadlineMs: 60_000, sleep: async (ms) => (t += ms), now: () => t, log() {}, parallel: 2, tmp: await mkdtemp(join(tmpdir(), 'atlas-test-')) };
  await assert.rejects(transferTables(tables.cid.toString(), deps), (e) => e instanceof TransferFailed && /parts\/0\/cid\?format=car not available from any gateway/.test(e.reason));
  assert.ok(aborted, 'the request in flight was aborted, not waited for');
});

const transferring = (failures = {}) => {
  const done = [];
  return { done, transfer: async (t) => (failures[t.cid] ? Promise.reject(failures[t.cid]) : done.push(t.cid)) };
};
const quiet = { log: () => {}, error: () => {} };

test('one failed publication is withdrawn and the run goes on with the others', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const { done, transfer } = transferring({ [CID_A]: new TransferFailed(CID_A, 'not available from any gateway') });
  const held = await runTransfers(pages, null, {}, { transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(holds({ held }), ['withdrawn FL/lee county']);
  assert.equal(held[0].reason, 'not available from any gateway');
  assert.deepEqual(done, [CID_C, CID_D], "lee's tables root is not attempted, fulton is published");
});

test('a group that lost a root to one whose transfer then failed is not withdrawn with it', async () => {
  // lee (merged first) and fulton claim CID_A; lee's tables root cannot be served.
  const pages = [at(LEE, page()), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  const { done, transfer } = transferring({ [CID_B]: new TransferFailed(CID_B, 'not available from any gateway') });
  const held = await runTransfers(pages, null, { claimed: (path) => (path === LEE ? 1 : 2) }, { transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(holds({ held }), ['withdrawn FL/lee county'], 'fulton is publishable now; the next run transfers it');
  assert.deepEqual(done, [CID_A], "fulton's roots were not transferred while it looked like the loser");
  // When lee goes through, fulton's claim is withdrawn.
  const fine = transferring();
  assert.deepEqual(holds({ held: await runTransfers(pages, null, { claimed: (path) => (path === LEE ? 1 : 2) }, { transfer: fine.transfer, down: async () => undefined, ...quiet }) }), ['withdrawn GA/fulton county']);
});

test('a run withdraws one failed publication; more failing with it are deferred, since that may be the network', async () => {
  const unavailable = (cid) => new TransferFailed(cid, 'not available from any gateway');
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const { transfer } = transferring({ [CID_A]: unavailable(CID_A), [CID_C]: unavailable(CID_C) });
  const held = await runTransfers(pages, null, {}, { transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(holds({ held }), ['withdrawn FL/lee county', 'deferred GA/fulton county']);
  assert.match(held[1].reason, /not withdrawn: this run already withdrew a publication/);
});

test('a run for one county never withdraws another county\'s publication', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const { done, transfer } = transferring({ [CID_C]: new TransferFailed(CID_C, 'not available from any gateway within 1 min') });
  const held = await runTransfers(pages, indexOf(page()), { only: 'FL/lee' }, { transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(holds({ held }), ['deferred GA/fulton county']);
  assert.deepEqual(done, [CID_A, CID_B]);
});

test('during an outage nothing is withdrawn: the failing group is deferred and the rest is not attempted', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const { done, transfer } = transferring({ [CID_A]: new TransferFailed(CID_A, 'not available from any gateway') });
  let checks = 0;
  const down = async () => (checks++ ? 'no gateway serves the published root' : undefined); // fine before the run, down at the failure
  const held = await runTransfers(pages, null, {}, { transfer, down, ...quiet });
  assert.deepEqual(holds({ held }), ['deferred FL/lee county', 'deferred GA/fulton county']);
  assert.match(held[1].reason, /^not attempted: no gateway serves/);
  assert.deepEqual(done, []);
  // Down before the first transfer: nothing is done, and nothing may be indexed.
  assert.equal(await runTransfers(pages, null, {}, { transfer, down: async () => 'Filebase does not answer', ...quiet }), undefined);
  assert.deepEqual(done, []);
});

test('a run keeps to its time: a root gets what is left of it, and what does not fit is deferred unattempted', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  let clock = 0;
  const given = [];
  const transfer = async (t, { timeoutMs }) => {
    given.push([t.cid, timeoutMs]);
    clock += 40;
  };
  const held = await runTransfers(pages, null, {}, { transfer, down: async () => undefined, now: () => clock, budgetMs: 100, rootMs: 50, ...quiet });
  assert.deepEqual(given, [[CID_A, 50], [CID_B, 50], [CID_C, 20]]);
  assert.deepEqual(holds({ held }), ['deferred GA/fulton county']);
  assert.equal(held[0].reason, 'not attempted: the run was out of time');
});

test('a root is copied in a process of its own: its verdict comes back, and a process that dies or hangs is an ordinary error', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'atlas-test-'));
  const script = join(dir, 'child.mjs');
  // Stands in for transfer-roots.mjs --one: behaves as the target's cid says.
  writeFileSync(script, `
    import { writeFileSync } from 'node:fs';
    const arg = (n) => process.argv[process.argv.indexOf(n) + 1];
    const { cid } = JSON.parse(arg('--one'));
    if (cid === 'ok') writeFileSync(arg('--result'), '{"ok":true}');
    else if (cid === 'unpublishable') { writeFileSync(arg('--result'), '{"failed":"not available from any gateway"}'); process.exit(1); }
    else if (cid === 'rpc') { writeFileSync(arg('--result'), '{"error":"dag/import: HTTP 500"}'); process.exit(1); }
    else if (cid === 'deadline') { writeFileSync(arg('--result'), JSON.stringify({ error: process.env.ATLAS_DEADLINE ?? 'none' })); process.exit(1); }
    else if (cid === 'dies') process.abort();
    else await new Promise((r) => setTimeout(r, 60_000));
  `);
  const run = (cid, ms = 30_000) => inChild({ cid }, ms, [script]);
  await run('ok');
  await assert.rejects(run('unpublishable'), (e) => e instanceof TransferFailed && e.cid === 'unpublishable' && e.reason === 'not available from any gateway');
  await assert.rejects(run('rpc'), (e) => !(e instanceof TransferFailed) && e.message === 'dag/import: HTTP 500');
  // The child is told when it must have reported: a little before it would be killed.
  const before = Date.now();
  await assert.rejects(run('deadline', 600_000), (e) => Number(e.message) >= before + 540_000 && Number(e.message) <= Date.now() + 540_000);
  await assert.rejects(run('dies'), (e) => !(e instanceof TransferFailed) && /ended on .* without a result/.test(e.message));
  await assert.rejects(run('hangs', 300), (e) => !(e instanceof TransferFailed) && /ended on SIGTERM without a result/.test(e.message));
});

test('an error that is not the publication\'s fault, or a failure on a published root, is deferred', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const rpcError = transferring({ [CID_A]: new Error('dag/import: HTTP 500') });
  assert.deepEqual(holds({ held: await runTransfers(pages, null, {}, { transfer: rpcError.transfer, down: async () => undefined, ...quiet }) }), ['deferred FL/lee county']);
  assert.deepEqual(rpcError.done, [CID_C, CID_D]);
  // --all: lee is published already; failing to copy it again takes nothing off main.
  const again = transferring({ [CID_A]: new TransferFailed(CID_A, 'not available from any gateway') });
  const held = await runTransfers(pages, indexOf(page(), fulton()), { all: true }, { transfer: again.transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(holds({ held }), ['deferred FL/lee county']);
  assert.match(held[0].reason, /^already published, but it would not transfer again: /);
});

test('outage judges the service on the last published roots: a gateway serves the hashed bytes of one and Filebase lists it pinned', async () => {
  const index = { counties: [{ groups: { a: { cid: CID_A, published_at: '2026-01-01T00:00:00.000Z' }, b: { cid: CID_C, published_at: '2026-02-01T00:00:00.000Z' }, c: { cid: CID_D } } }] };
  assert.deepEqual(latestPublished(index), [CID_C, CID_A, CID_D]);
  assert.deepEqual(latestPublished(index, 1), [CID_C]);
  assert.deepEqual(latestPublished(null), []);
  const canary = await block({ label: 'CountyIndex', shards: [] });
  const other = await block({ label: 'CountyIndex', shards: [], n: 2 });
  const [cid, cid2] = [canary.cid.toString(), other.cid.toString()];
  const good = async (url) => new Response(url.includes(cid2) ? other.bytes : canary.bytes);
  const pinnedAll = async (path) => [{ Keys: { [new URL(`x:?${path.split('?')[1]}`).searchParams.get('arg')]: { Type: 'recursive' } } }];
  const deps = { gateways: ['https://g', 'https://g2'], sleep: async () => {}, fetch: good, rpc: pinnedAll };
  assert.equal(await outage([cid], deps), undefined);
  assert.equal(await outage([], { ...deps, fetch: async () => new Response('', { status: 504 }) }), undefined, 'an empty registry has nothing to judge by');
  assert.match(await outage([cid], { ...deps, fetch: async () => new Response('', { status: 504 }) }), /^no gateway serves the published root .*HTTP 504/);
  assert.match(await outage([cid], { ...deps, fetch: async () => new Response('<html>captive portal</html>') }), /^no gateway serves the published root .*bytes do not hash to the CID/, 'a 200 is not proof');
  assert.equal(await outage([cid], { ...deps, fetch: async (url) => (url.startsWith('https://g2/') ? good(url) : new Response('<html>')) }), undefined, 'the second gateway serves it');
  assert.match(await outage([cid], { ...deps, rpc: async () => { throw new Error('pin/ls: HTTP 401'); } }), /^Filebase does not answer for the published root .*HTTP 401/);
  assert.match(await outage([cid], { ...deps, rpc: async () => [{}] }), /^Filebase does not list the published root/);
  let calls = 0;
  assert.equal(await outage([cid], { ...deps, gateways: ['https://g'], fetch: async (url) => (calls++ ? good(url) : new Response('', { status: 504 })) }), undefined, 'a blip is not an outage');
  // The newest published root has itself gone missing: that is its problem, not an outage.
  const lostPin = async (path) => (path.includes(cid) ? [{}] : pinnedAll(path));
  assert.equal(await outage([cid, cid2], { ...deps, rpc: lostPin }), undefined);
  assert.equal(await outage([cid, cid2], { ...deps, fetch: async (url) => (url.includes(cid2) ? good(url) : new Response('', { status: 404 })) }), undefined);
});

async function rawFixture(f, bytes = f.tables.bytes) {
  const manifest = await block(bytes, raw);
  const tables = String(manifest.cid);
  const cid = String(f.index.cid);
  const pages = [at(LEE, page({ groups: { county: group({ cid, tables }) } }))];
  const url = `${f.G}/ipfs/${tables}?format=raw`;
  const fetch = async (path, init) => path === url ? new Response(bytes) : f.deps.fetch(path, init);
  const deps = { ...f.deps, fetch, deadlineMs: 0 };
  return { cid, tables, pages, deps };
}

test('a pinned raw tables block cannot publish a group until every distinct part is pinned too', async () => {
  const f = await fixture();
  const { cid, tables, pages, deps } = await rawFixture(f);
  const pins = new Set([cid, tables]);
  const check = () => publishable(pages, indexOf(page()), {
    ...deps,
    pinned: async (root) => ({ pinned: pins.has(root), why: 'not listed' }),
  });
  const held = await check();
  assert.equal(held.pages[0].page.groups.county.tables, CID_B, 'keep the published version');
  assert.equal(held.left[0].root, String(f.part.cid));
  pins.add(String(f.part.cid));
  assert.deepEqual((await check()).left, []);
});

test('an opaque JSON codec cannot qualify for the legacy recursive tables pin shortcut', async () => {
  const f = await fixture();
  const json = await block(f.tables.bytes, { ...raw, code: 0x0200 });
  const pages = [at(LEE, page({ groups: { county: group({ cid: String(f.index.cid), tables: String(json.cid) }) } }))];
  const { left } = await publishable(pages, null, { pinned: async () => ({ pinned: true }) });
  assert.match(left[0]?.reason ?? '', /unsupported tables codec/);
});

test('the index holds a raw tables block for another county even if every CID is pinned', async () => {
  const f = await fixture();
  const { pages, deps } = await rawFixture(f);
  pages[0].page.groups.county.cid = CID_A;
  const result = await publishable(pages, null, { ...deps, pinned: async () => ({ pinned: true }) });
  assert.match(result.left[0]?.reason ?? '', /county_root/);
});

test('default S3 transfer repairs a missing part of already pinned raw tables by CID', async (t) => {
  const f = await s3Fixture();
  t.after(f.s3.close);
  const { tables, pages, deps } = await rawFixture(f);
  f.s3.pinned.add(tables);
  await transferOne(planTransfers(pages, null).targets[1], deps);
  assert.ok(f.s3.pinned.has(String(f.part.cid)));
  assert.equal(f.s3.objects.size, 1);
  assert.deepEqual(f.fetched, [`${f.G}/ipfs/${f.part.cid}?format=car`]);
  assert.deepEqual(readdirSync(f.tmp), []);
});

test('S3 pins each distinct part then the exact raw tables bytes alone, without fetching the archive', async (t) => {
  const f = await s3Fixture();
  t.after(f.s3.close);
  const node = dagJson.decode(f.tables.bytes);
  node.tables.other = node.tables.address;
  const bytes = Buffer.from(JSON.stringify(node) + '\n');
  const { tables, pages, deps } = await rawFixture(f, bytes);
  pages[0].page.groups.county.car = CID_C;
  await transferOne(planTransfers(pages, null).targets[1], deps);
  assert.deepEqual([...f.s3.pinned], [String(f.part.cid), tables]);
  const last = [...f.s3.objects.values()].at(-1);
  assert.deepEqual(await carOf(last.body), { roots: [tables], blocks: [tables] });
  const reader = await CarReader.fromBytes(last.body);
  assert.deepEqual(Buffer.from((await reader.get((await reader.getRoots())[0])).bytes), bytes);
  assert.deepEqual(f.fetched, [`${f.G}/ipfs/${f.part.cid}?format=car`]);
  assert.deepEqual(readdirSync(f.tmp), []);
});

test('RPC pins the part and raw tables as separate roots and checks their pins', async () => {
  const f = await fixture();
  const { tables, pages, deps } = await rawFixture(f);
  await transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc' });
  assert.deepEqual([...f.pinned], [String(f.part.cid), tables]);
  assert.deepEqual(f.fetched, [`${f.G}/ipfs/${f.part.cid}?format=car`]);
});

async function chunkedPart(f) {
  const first = await block(Buffer.alloc(262144), raw);
  const last = f.part;
  const root = await block({
    Links: [first, last].map(({ cid, bytes }) => ({ Hash: cid, Name: '', Tsize: bytes.length })),
    // UnixFS File, size 262151, chunk sizes 262144 and 7.
    Data: Uint8Array.of(8, 2, 24, 135, 128, 16, 32, 128, 128, 16, 32, 7),
  }, dagPb);
  const node = dagJson.decode(f.tables.bytes);
  node.tables.address.parts = [{ cid: root.cid, bytes: 262151, rows: 1 }];
  const manifest = await rawFixture(f, dagJson.encode(node));
  const url = `${f.G}/ipfs/${root.cid}?format=car`;
  const blocks = [root, first, last];
  const fetch = manifest.deps.fetch;
  manifest.deps.fetch = async (path, init) => path === url ? new Response(await car(root.cid, blocks)) : fetch(path, init);
  return { ...manifest, blocks, part: String(root.cid) };
}

test('RPC retains a multi-block UnixFS Parquet part of raw tables under the file CID', async () => {
  const f = await fixture();
  const { tables, pages, deps, part } = await chunkedPart(f);
  await transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc' });
  assert.deepEqual([...f.pinned], [part, tables]);
});

test('raw tables retry a cleanly truncated UnixFS part on the next gateway', async () => {
  const f = await fixture();
  const { tables, pages, deps, part, blocks } = await chunkedPart(f);
  const fetch = async (url, init) => url === `${f.G}/ipfs/${part}?format=car`
    ? new Response(await car(blocks[0].cid, blocks.slice(0, -1)))
    : deps.fetch(url.replace(f.G2, f.G), init);
  await transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc', fetch, gateways: [f.G, f.G2] });
  assert.deepEqual([...f.pinned], [part, tables]);
});

test('raw tables defer an incomplete gateway export even when its UnixFS root hashes correctly', async (t) => {
  const f = await s3Fixture();
  t.after(f.s3.close);
  const { pages, deps, blocks } = await chunkedPart(f);
  const missing = blocks.pop();
  await assert.rejects(transferOne(planTransfers(pages, null).targets[1], { ...deps, s3PartBytes: 1 << 20 }), (e) =>
    !(e instanceof TransferFailed) && e.message.includes(String(missing.cid)));
  assert.equal(f.s3.objects.size, 0);
  assert.deepEqual(readdirSync(f.tmp), []);
});

test('raw tables defer a part export that ends before the CAR header', async () => {
  const f = await fixture();
  const { cid, pages, deps } = await rawFixture(f);
  f.pinned.add(cid);
  for (const response of [() => new Response(''), () => new Response(new ReadableStream({ start(c) { c.error(new Error('ECONNRESET')); } }))]) {
    const fetch = async (url, init) => url.endsWith('?format=car') ? response() : deps.fetch(url, init);
    const transfer = (target) => transferOne(target, { ...deps, via: 'rpc', fetch });
    const held = await runTransfers(pages, null, {}, { ...quiet, down: async () => undefined, transfer });
    assert.deepEqual(holds({ held }), ['deferred FL/lee county']);
  }
  assert.deepEqual(f.calls, []);
});

test('retry of raw tables skips only confirmed part pins after a failed S3 import', async (t) => {
  const second = await block(Buffer.from('second'), raw);
  let fail = true;
  const f = await s3Fixture({ pins: (root) => fail && root === String(second.cid) ? 'failed' : 'pinned' });
  t.after(f.s3.close);
  const node = dagJson.decode(f.tables.bytes);
  node.tables.address.parts.push({ cid: second.cid, bytes: 6, rows: 1 });
  const { tables, pages, deps } = await rawFixture(f, dagJson.encode(node));
  const [archive, target] = planTransfers(pages, null).targets;
  f.s3.pinned.add(archive.cid);
  const secondUrl = `${f.G}/ipfs/${second.cid}?format=car`;
  const fetch = deps.fetch;
  deps.fetch = async (url, init) => url === secondUrl ? new Response(await car(second.cid, [second])) : fetch(url, init);
  await assert.rejects(transferOne(target, deps), /Pinning-Status: failed/);
  assert.deepEqual([...f.s3.pinned], [archive.cid, String(f.part.cid)]);
  fail = false;
  await transferOne(target, deps);
  assert.deepEqual([...f.s3.pinned], [archive.cid, String(f.part.cid), String(second.cid), tables]);
  assert.deepEqual(f.fetched, [`${f.G}/ipfs/${f.part.cid}?format=car`], 'the first part was downloaded only once');
});

test('a corrupt part of pinned raw tables fails RPC transfer even with cached progress', async () => {
  const f = await fixture();
  const { tables, pages, deps, blocks } = await chunkedPart(f);
  f.pinned.add(tables);
  writeFileSync(join(f.tmp, `${tables}.json`), JSON.stringify([String(blocks[0].cid)]));
  blocks[1].bytes[0] ^= 1;
  await assert.rejects(transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc', progressDir: f.tmp }), (e) =>
    e instanceof TransferFailed && e.message.includes(String(blocks[1].cid)) && e.message.includes('does not hash'));
  assert.deepEqual(f.calls, []);
});

test('malformed raw tables stay out of the index without blocking other groups', async () => {
  const f = await fixture();
  const node = dagJson.decode(f.tables.bytes);
  node.tables.address.parts[0].cid = String(f.part.cid);
  const { pages, deps } = await rawFixture(f, dagJson.encode(node));
  const result = await publishable([...pages, at(FULTON, fulton())], null, { ...deps, pinned: async () => ({ pinned: true }) });
  assert.deepEqual(buildEntries(result.pages, () => undefined).map((entry) => entry.county), ['fulton']);
  assert.match(result.left[0].reason, /CID link/);
});

test('a pinned raw tables block with no part list cannot bypass retention checks', async () => {
  const f = await fixture();
  const node = dagJson.decode(f.tables.bytes);
  for (const address of [{ rows: 1 }, { rows: 1, parts: [] }]) {
    node.tables.address = address;
    const { pages, tables, deps } = await rawFixture(f, dagJson.encode(node));
    f.pinned.add(tables);
    await assert.rejects(transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc' }), /address.*parts/);
  }
});

test('moving a group already in the index still schedules raw tables to repair any lost part pins', async () => {
  const { pages, tables } = await rawFixture(await fixture());
  const previous = indexOf(pages[0].page);
  const moved = [at(FULTON, fulton(pages[0].page.groups))];
  assert.deepEqual(cids(planTransfers(moved, previous)), [tables]);
  assert.deepEqual(cids(planTransfers(pages, previous)), []);
});

test('raw tables reject an archive link masquerading as a Parquet part', async () => {
  const f = await fixture();
  const node = dagJson.decode(f.tables.bytes);
  node.tables.address.parts[0].cid = f.index.cid;
  const { pages, deps } = await rawFixture(f, dagJson.encode(node));
  f.pinned.add(String(f.index.cid));
  await assert.rejects(transferOne(planTransfers(pages, null).targets[1], { ...deps, via: 'rpc' }), /Parquet part/);
});

test('the index lists an owed group only when Filebase has both its roots pinned, and says which groups it left out and why', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const ask = (pinnedRoots, why = 'not listed') => async (cid) => (pinnedRoots.includes(cid) ? { pinned: true } : { pinned: false, why });
  const listed = async (pinned, index = indexOf(page())) => {
    const { pages: out, left } = await publishable(pages, index, { pinned });
    return [buildEntries(out, () => undefined).map((e) => `${e.state}/${e.county}`), left.map((h) => `${h.county} ${h.key}: ${h.reason}`)];
  };
  assert.deepEqual(await listed(ask([CID_C, CID_D])), [['FL/lee', 'GA/fulton'], []]);
  assert.deepEqual(await listed(ask([CID_C])), [['FL/lee'], [`GA/fulton county: Filebase does not list ${CID_D} as pinned (not listed)`]], 'the tables root did not arrive');
  // Filebase did not answer: the group is left out, and reported, not passed over.
  assert.deepEqual(await listed(ask([], 'pin/ls: HTTP 500')), [['FL/lee'], [`GA/fulton county: Filebase does not list ${CID_C} as pinned (pin/ls: HTTP 500)`]]);
  assert.deepEqual((await listed(ask([]), null))[0], [], 'an empty registry stays empty');
  // Pinned or not, a root another group holds is not listed twice.
  const twice = [at(LEE, page()), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  const { pages: out, left } = await publishable(twice, indexOf(page()), { pinned: ask([CID_A, CID_D]) });
  assert.deepEqual(buildEntries(out, () => undefined).map((e) => `${e.state}/${e.county}`), ['FL/lee']);
  assert.deepEqual(holds({ held: left }), ['withdrawn GA/fulton county']);
});

test('a county whose roots are not pinned does not hold back the others: it keeps its published entry, or stays out', async () => {
  // Lee was published on CID_A/CID_B; main now has a new lee version and a new county, fulton.
  const LEE2 = { county: group({ cid: CID_C, tables: CID_D }) };
  const pages = [at(LEE, page({ groups: LEE2 })), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_B }) }))];
  const index = indexOf(page());
  const unpinned = async () => ({ pinned: false, why: 'not listed' });
  const { pages: out, left } = await publishable(pages, index, { pinned: unpinned });
  const entries = buildEntries(out, () => undefined);
  assert.deepEqual(entries.map((e) => [`${e.state}/${e.county}`, e.groups.county.cid, e.groups.county.tables]), [['FL/lee', CID_A, CID_B]], 'lee keeps its published version; fulton, never published, is not listed');
  assert.deepEqual(holds({ held: left }), ['deferred FL/lee county', 'deferred GA/fulton county']);
});

test('the job summary names each group left out, what the index lists for it instead, and why', () => {
  const published = publishedGroup(indexOf(page()));
  assert.equal(leftOutSummary([], published), '');
  const left = [
    { path: LEE, county: 'FL/lee', key: 'county', kind: 'deferred', cid: CID_C, reason: `Filebase does not list ${CID_C} as pinned (not listed)` },
    { path: FULTON, county: 'GA/fulton', key: 'county', kind: 'deferred', cid: CID_D, reason: 'gateway https://secret-gw.example/ipfs/x | HTTP 504\nretry' },
  ];
  const prev = process.env.ATLAS_GATEWAYS;
  process.env.ATLAS_GATEWAYS = 'https://secret-gw.example/';
  try {
    const md = leftOutSummary(left, published);
    assert.match(md, /^### 2 publication\(s\) on main left out of the index$/m);
    assert.ok(md.includes(`| FL/lee | county | deferred | previous version (\`${CID_A}\`) | Filebase does not list ${CID_C} as pinned (not listed) |`));
    assert.ok(md.includes('| GA/fulton | county | deferred | nothing (never published) | gateway https://<private gateway>/ipfs/x \\| HTTP 504 retry |'));
    assert.ok(!md.includes('secret-gw'));
  } finally {
    if (prev === undefined) delete process.env.ATLAS_GATEWAYS;
    else process.env.ATLAS_GATEWAYS = prev;
  }
});

test('the index step asks about every owed root, unless Filebase cannot even list what it published last', async () => {
  const asked = [];
  const status = (pinnedRoots) => async (cid, opts) => (asked.push([cid, opts?.tries]), pinnedRoots.includes(cid) ? { pinned: true } : { pinned: false, why: 'pin/ls: HTTP 500' });
  // Filebase works (it lists a published root): an unpinned owed root is asked about, three tries, and so is the next one.
  let pinned = await pinLookup([CID_A, CID_B], status([CID_B]));
  assert.deepEqual(await pinned(CID_C), { pinned: false, why: 'pin/ls: HTTP 500' });
  assert.deepEqual(await pinned(CID_B), { pinned: true });
  assert.deepEqual(asked.slice(-2), [[CID_C, 3], [CID_B, 3]]);
  // It lists none of them: nothing more is asked, every owed root is left out and says why.
  asked.length = 0;
  pinned = await pinLookup([CID_A, CID_B], status([]));
  assert.match((await pinned(CID_C)).why, /^not asked: /);
  assert.deepEqual(asked.map(([cid]) => cid), [CID_A, CID_B]);
  // An empty registry has nothing to judge by.
  assert.deepEqual(await (await pinLookup([], status([CID_C])))(CID_C), { pinned: true });
});

test('a failure reason posted in an issue names no private gateway', () => {
  const env = { ATLAS_GATEWAYS: 'https://secret-gw.example/, https://other.example' };
  const reason = '/ipfs/x not available from any gateway within 20 min: https://secret-gw.example/ipfs/x: HTTP 504; https://ipfs.filebase.io/ipfs/x: HTTP 504; https://other.example/ipfs/x: timeout';
  assert.equal(redactGateways(reason, env), '/ipfs/x not available from any gateway within 20 min: https://<private gateway>/ipfs/x: HTTP 504; https://ipfs.filebase.io/ipfs/x: HTTP 504; https://<private gateway>/ipfs/x: timeout');
  assert.equal(redactGateways(reason, {}), reason);
});

test('pinStatus tells a listed pin from a missing one and from a call that failed, and asks again', async () => {
  const listed = async () => [{ Keys: { [CID_A]: { Type: 'recursive' } } }];
  assert.deepEqual(await pinStatus(CID_A, { call: listed }), { pinned: true });
  assert.deepEqual(await pinStatus(CID_A, { call: async () => [{}] }), { pinned: false, why: 'not listed' });
  assert.deepEqual(await pinStatus(CID_A, { call: async () => { throw new Error('pin/ls: HTTP 500'); } }), { pinned: false, why: 'pin/ls: HTTP 500' });
  let calls = 0;
  const flaky = async () => (calls++ ? listed() : Promise.reject(new Error('pin/ls: HTTP 500')));
  assert.deepEqual(await pinStatus(CID_A, { call: flaky, tries: 3, sleep: async () => {} }), { pinned: true });
  assert.equal(calls, 2);
});

test('pinStatus counts a recursive pin in one of the other buckets (ATLAS_PINNED_BUCKETS), and names it', async () => {
  const asked = [];
  const call = async (path, opts) => (asked.push(opts?.bucket ?? 'own'), opts?.bucket === 'oracle' ? [{ Keys: { [CID_A]: { Type: 'recursive' } } }] : [{}]);
  assert.deepEqual(await pinStatus(CID_A, { call, buckets: ['other', 'oracle'] }), { pinned: true, bucket: 'oracle' });
  assert.deepEqual(asked, ['own', 'other', 'oracle'], 'the registry bucket first, then each other bucket in order');
  const failing = async (path, opts) => (opts?.bucket ? [{}] : Promise.reject(new Error('pin/ls: HTTP 500')));
  assert.deepEqual(await pinStatus(CID_A, { call: failing, buckets: ['oracle'] }), { pinned: false, why: 'pin/ls: HTTP 500' }, 'the why is the own bucket call\'s');
  assert.deepEqual(pinnedBuckets({ ATLAS_PINNED_BUCKETS: ' a, ,b ' }), ['a', 'b']);
  assert.deepEqual(pinnedBuckets({}), []);
});

test('ATLAS_PINNED_BUCKETS=* asks every bucket of the account but the registry\'s own, listing them once; a failed listing counts as none', async () => {
  let lists = 0;
  const failing = async () => (lists++, Promise.reject(new Error('HTTP 403')));
  assert.deepEqual(await pinnedBuckets({ ATLAS_PINNED_BUCKETS: '*' }, failing), [], 'a failed listing: only the own bucket is asked');
  const list = async () => (lists++, ['elephant-atlas', 'oracle-a', 'oracle-b']);
  assert.deepEqual(await pinnedBuckets({ ATLAS_PINNED_BUCKETS: '*' }, list), ['oracle-a', 'oracle-b'], 'listed again after the failure');
  assert.deepEqual(await pinnedBuckets({ ATLAS_PINNED_BUCKETS: '*' }, list), ['oracle-a', 'oracle-b']);
  assert.equal(lists, 2, 'one failed listing, then one listing for the rest of the process');
});

test('every withdrawn group gets its issue: one that cannot be opened is retried, reported, and does not stop the rest', async () => {
  const issues = [heldGroup(LEE, page(), 'county'), heldGroup(FULTON, fulton(), 'county')].map((h) => revertedIssue(h, 'abc123', 'https://run'));
  const opened = [];
  const errors = [];
  let leeTries = 0;
  const create = (title) => {
    if (title.includes('FL/lee') && ++leeTries) throw new Error('HTTP 403 rate limit');
    opened.push(title);
  };
  const unopened = await openIssues(issues, { create, sleep: async () => {}, error: (l) => errors.push(l) });
  assert.equal(leeTries, 3);
  assert.deepEqual(opened, [`Publication reverted: GA/fulton ${CID_C}`]);
  assert.deepEqual(unopened, [`Publication reverted: FL/lee ${CID_A}`]);
  assert.match(errors[0], /^::error title=Issue not opened: Publication reverted: FL\/lee .*withdrawn from `main` in abc123/);
});

test('a publication that has waited too long gets one issue, and one taken off main does not', () => {
  const hour = 3_600_000;
  const now = Date.parse('2026-11-12T12:00:00Z');
  const since = (path) => (path === LEE ? '2026-11-11T12:00:00.000Z' : '2026-11-12T10:00:00.000Z'); // lee a day ago, fulton two hours ago
  const left = [
    { ...heldGroup(LEE, page(), 'county'), kind: 'deferred', reason: 'dag/import: HTTP 500' },
    { ...heldGroup(FULTON, fulton(), 'county'), kind: 'deferred', reason: 'x' },
    { ...heldGroup(LEE, page({ groups: { hoa: group({ cid: CID_D }) } }), 'hoa'), kind: 'withdrawn' },
  ];
  const issues = pendingIssues(left, 'https://run', { since, olderThan: now - 12 * hour, isOpen: () => false });
  assert.deepEqual(issues.map((i) => i.title), ['Publication pending: FL/lee county']);
  assert.match(issues[0].body, /has been on `main` since 2026-11-11T12:00:00.000Z and is not published.*last reason: dag\/import: HTTP 500/s);
  assert.deepEqual(pendingIssues(left, 'https://run', { since, olderThan: now - 12 * hour, isOpen: () => true }), [], 'not opened twice');
});

// ---- a registry with a remote, for the commits the publish run pushes
const g = (dir, ...args) => execFileSync('git', ['-C', dir, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
function remoteRegistry(files) {
  const remote = registry({});
  g(remote, 'init', '-q', '--bare', '-b', 'main');
  const clone = () => {
    const dir = registry({});
    g(dir, 'init', '-q', '-b', 'main');
    for (const [k, v] of [['user.name', 't'], ['user.email', 't@t'], ['commit.gpgsign', 'false']]) g(dir, 'config', k, v);
    g(dir, 'remote', 'add', 'origin', remote);
    return dir;
  };
  const dev = clone();
  /** Commit `files` ({ path: object | null }, null deletes) on main and push: one merged pull request. */
  const merge = (message, changes) => {
    for (const [path, value] of Object.entries(changes)) {
      if (value === null) rmSync(join(dev, path));
      else {
        mkdirSync(dirname(join(dev, path)), { recursive: true });
        writeFileSync(join(dev, path), JSON.stringify(value, null, 2) + '\n');
      }
    }
    g(dev, 'add', '-A');
    g(dev, 'commit', '-q', '-m', message);
    g(dev, 'push', '-q', 'origin', 'HEAD:main');
  };
  merge('main', files);
  const run = clone();
  g(run, 'pull', '-q', 'origin', 'main');
  const pageOnMain = (path) => {
    try {
      return JSON.parse(g(remote, 'show', `main:${path}`));
    } catch {
      return null;
    }
  };
  return { remote, run, merge, pageOnMain };
}

test('the index commit is pushed on top of a main that moved during the run', () => {
  const { remote, run, merge } = remoteRegistry({ [LEE]: page(), 'index.json': {} });
  merge('another publication', { 'counties/FL/polk.json': {} });
  writeFileSync(`${run}/index.json`, '{"version":1}');
  g(run, 'commit', '-q', '-am', 'Publish index.json');
  pushToMain(run);
  assert.deepEqual(g(remote, 'log', '--format=%s', 'main').split('\n'), ['Publish index.json', 'another publication', 'main']);
  assert.equal(g(remote, 'show', 'main:index.json'), '{"version":1}');
});

test('an index commit made on a branch that is not main is not pushed', () => {
  const { remote, run } = remoteRegistry({ [LEE]: page(), 'index.json': {} });
  const tip = g(remote, 'rev-parse', 'main');
  writeFileSync(`${run}/README.md`, 'a commit of some feature branch\n');
  g(run, 'add', '-A');
  g(run, 'commit', '-q', '-m', 'not on main');
  writeFileSync(`${run}/index.json`, '{"version":1}');
  g(run, 'commit', '-q', '-am', 'Publish index.json');
  assert.throws(() => pushToMain(run), /this checkout is not main/);
  assert.equal(g(remote, 'rev-parse', 'main'), tip);
});

test('withdrawing a group does not touch a later merge to the same page, and main moving is not a conflict', () => {
  // A added group county (its root then failed); B added group hoa to the same page; C merged elsewhere mid-run.
  const a = page();
  const b = page({ groups: { ...a.groups, hoa: group({ cid: CID_C, tables: CID_D }) } });
  const { remote, run, merge, pageOnMain } = remoteRegistry({ 'index.json': indexOf() });
  merge('A', { [LEE]: a });
  merge('B', { [LEE]: b });
  g(run, 'pull', '-q', 'origin', 'main');
  merge('C', { [FULTON]: fulton({ county: group({ cid: CID_D, tables: CID_C }) }) });
  const { sha, done } = withdraw(run, [heldGroup(LEE, a, 'county')]);
  assert.equal(done.length, 1);
  assert.deepEqual(pageOnMain(LEE).groups, { hoa: b.groups.hoa });
  assert.ok(pageOnMain(FULTON), 'the merge that landed during the run is still there');
  assert.equal(g(remote, 'rev-parse', 'main'), sha);
  assert.match(g(remote, 'log', '-1', '--format=%s', 'main'), /^Withdraw FL\/lee county: not publishable \[skip ci\]$/);
  // Again: nothing holds the failed roots any more, so nothing is pushed, whatever else lies in the workspace.
  writeFileSync(`${run}/held.json`, '[]');
  assert.deepEqual(withdraw(run, [heldGroup(LEE, a, 'county')]), { done: [] });
  assert.equal(g(remote, 'rev-parse', 'main'), sha);
});

test('a failed supersede goes back to the published group verbatim, and failing again changes nothing (no revert of a revert)', () => {
  // lee is published with a car file. M1 supersedes it (never indexed), M2 supersedes M1; M2 fails, then M1's root too.
  const published = page({ groups: { county: group({ car: CID_D }) } });
  const m1 = page({ groups: { county: group({ cid: CID_C, tables: CID_D }) } });
  const m2 = page({ groups: { county: group({ cid: CID_D, tables: CID_C }) } });
  const { remote, run, merge, pageOnMain } = remoteRegistry({ [LEE]: published, 'index.json': indexOf(published) });
  merge('M1', { [LEE]: m1 });
  merge('M2', { [LEE]: m2 });
  withdraw(run, [heldGroup(LEE, m2, 'county')]);
  assert.deepEqual(pageOnMain(LEE), published, 'back to the published group, car included, not to M1');
  const tip = g(remote, 'rev-parse', 'main');
  assert.deepEqual(withdraw(run, [heldGroup(LEE, m1, 'county'), heldGroup(LEE, m2, 'county')]), { done: [] });
  assert.equal(g(remote, 'rev-parse', 'main'), tip);
});

test('a group the index step published after all is not withdrawn and gets no issue', () => {
  // The transfer step withdrew fulton (its pin check flaked), but Filebase had it and the index lists it.
  const { remote, run } = remoteRegistry({ [LEE]: page(), [FULTON]: fulton(), 'index.json': indexOf(page(), fulton()) });
  const tip = g(remote, 'rev-parse', 'main');
  assert.deepEqual(withdraw(run, [heldGroup(FULTON, fulton(), 'county')]), { done: [] });
  assert.equal(g(remote, 'rev-parse', 'main'), tip);
});

test('the IPNS name is only ever pointed at the index main has', () => {
  const { run, merge } = remoteRegistry({ [LEE]: page(), 'index.json': indexOf(page()) });
  const mine = readFileSync(`${run}/index.json`);
  requireMainIndex(run, mine);
  // A stale checkout: main's index has moved on.
  merge('Publish index.json', { [FULTON]: fulton(), 'index.json': indexOf(page(), fulton()) });
  assert.throws(() => requireMainIndex(run, mine), /not the one on main; the IPNS name was not touched/);
});

test('claimOrder is where on main a group got its current roots, per group', () => {
  const { run, merge } = remoteRegistry({ 'index.json': {} });
  merge('lee county', { [LEE]: page() });
  merge('fulton', { [FULTON]: fulton() });
  merge('lee hoa, same page', { [LEE]: page({ groups: { county: group(), hoa: group({ cid: CID_C, tables: CID_D }) } }) });
  g(run, 'pull', '-q', 'origin', 'main');
  const at = claimOrder(run);
  assert.ok(at(LEE, 'county') < at(FULTON, 'county'));
  assert.ok(at(FULTON, 'county') < at(LEE, 'hoa'), "lee's page changed last, but its county group did not");
  assert.equal(at(LEE, 'nope'), undefined);
  // A page that was withdrawn (deleted) and published again counts from the second time.
  merge('withdraw fulton', { [FULTON]: null });
  merge('polk', { 'counties/FL/polk.json': page({ county: 'polk' }) });
  merge('fulton again', { [FULTON]: fulton() });
  g(run, 'pull', '-q', 'origin', 'main');
  const again = claimOrder(run);
  assert.ok(again('counties/FL/polk.json', 'county') < again(FULTON, 'county'));
  assert.equal(claimOrder('/nonexistent')(LEE, 'county'), undefined);
});

test('a withdrawn group does not take back roots main has given to another group meanwhile', () => {
  // lee is published with CID_A and superseded (CID_C), which then fails. During the run a merge gives CID_A to fulton.
  const superseded = page({ groups: { county: group({ cid: CID_C }), hoa: group({ cid: CID_D, tables: CID_C }) } });
  const { run, merge, pageOnMain } = remoteRegistry({ [LEE]: page(), 'index.json': indexOf(page()) });
  merge('supersede', { [LEE]: superseded });
  g(run, 'pull', '-q', 'origin', 'main');
  merge('fulton takes the freed root', { [FULTON]: fulton({ county: group({ cid: CID_A, tables: 'baguqeeraceyahyqrzlj3cdbhlhfyrtmk3qz7mvz4kk4fd5nqd4ybzuh3xuaa' }) }) });
  const { done } = withdraw(run, [heldGroup(LEE, superseded, 'county')]);
  assert.equal(done.length, 1);
  assert.deepEqual(Object.keys(pageOnMain(LEE).groups), ['hoa'], 'the group is dropped, not put back on a root that is no longer free');
  assert.equal(pageOnMain(FULTON).groups.county.cid, CID_A);
});

test('a page whose only group was never published is deleted, and a group someone changed since is left alone', () => {
  const { run, merge, pageOnMain } = remoteRegistry({ [LEE]: page(), 'index.json': indexOf(page()) });
  merge('new county', { [FULTON]: fulton() });
  const failed = heldGroup(FULTON, fulton(), 'county');
  merge('the author fixed it before the run got there', { [FULTON]: fulton({ county: group({ cid: CID_D, tables: CID_C }) }) });
  assert.deepEqual(withdraw(run, [failed]), { done: [] });
  assert.equal(pageOnMain(FULTON).groups.county.cid, CID_D);
  withdraw(run, [heldGroup(FULTON, pageOnMain(FULTON), 'county')]);
  assert.equal(pageOnMain(FULTON), null);
  assert.ok(pageOnMain(LEE));
});

test('token is base64 of access:secret:bucket', () => {
  assert.equal(token({ FILEBASE_ACCESS_KEY: 'a', FILEBASE_SECRET_KEY: 's' }), Buffer.from('a:s:elephant-atlas').toString('base64'));
  assert.throws(() => token({}), /required/);
});

test('poll returns the first truthy result or undefined at the limit', async () => {
  let t = 0;
  const clock = { now: () => t, sleep: async (ms) => (t += ms) };
  let n = 0;
  assert.equal(await poll(async () => (++n === 3 ? 'ok' : false), { limitMs: 100, intervalMs: 10, ...clock }), 'ok');
  assert.equal(await poll(async () => false, { limitMs: 100, intervalMs: 10, ...clock }), undefined);
});

// ---- transfer with a stubbed gateway and RPC

async function fixture(rpcReply, v2 = false) {
  const property = await block(v2 ? { label: 'County', entities: {}, relationships: {} } : { label: 'Seed', relationships: {} });
  const shard = await block(v2 ? { groups: [property.cid] } : { properties: [{ property_cid: property.cid, data_groups: {} }] });
  const index = await block(v2
    ? { label: 'DataGroupIndex', version: 2, schema: String((await block({ title: 'County' })).cid), count: 1, shards: [shard.cid] }
    : { label: 'CountyIndex', properties: 1, shards: [shard.cid], version: 1 });
  const part = await block(new TextEncoder().encode('parquet'), raw);
  const tables = await block({ label: 'CountyTables', county_root: index.cid, codec: 'zstd', tables: { address: { rows: 1, parts: [{ cid: part.cid, bytes: 7, rows: 1 }] } } });
  const G = 'https://gw.test';
  const G2 = 'https://gw2.test';
  const routes = {
    [`${G}/ipfs/${index.cid}?format=raw`]: () => new Response(index.bytes),
    [`${G}/ipfs/${index.cid}/shards/0?format=car`]: async () => new Response(await car(shard.cid, [index, shard, property])),
    [`${G}/ipfs/${tables.cid}?format=raw`]: () => new Response(tables.bytes),
    [`${G}/ipfs/${tables.cid}/tables/address/parts/0/cid?format=car`]: async () => new Response(await car(part.cid, [tables, part])),
    [`${G}/ipfs/${shard.cid}?format=car`]: async () => new Response(await car(shard.cid, [shard, property])),
    [`${G}/ipfs/${part.cid}?format=car`]: async () => new Response(await car(part.cid, [part])),
  };
  const fetched = [];
  const fetch = async (url) => {
    fetched.push(url);
    const key = url.replace(G2, G);
    return routes[key] ? routes[key]() : new Response('no', { status: 404 });
  };
  const calls = [];
  // Like Filebase: pin/ls lists a root only once a pinned import of it has pinned it.
  const pinned = new Set();
  const rpc = async (path, { body } = {}) => {
    if (path.startsWith('pin/ls')) {
      const arg = new URL(`x:?${path.split('?')[1]}`).searchParams.get('arg');
      return [{ Keys: pinned.has(arg) ? { [arg]: { Type: 'recursive' } } : {} }];
    }
    const reader = await CarReader.fromBytes(new Uint8Array(await body.get('file').arrayBuffer()));
    let n = 0;
    for await (const _ of reader.blocks()) n++;
    const [root] = await reader.getRoots();
    calls.push(`${path} root=${root} blocks=${n}`);
    const reply = (rpcReply ?? ((root, n) => [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }]))(root, n, path);
    const line = reply.find((l) => l.Root)?.Root;
    if (path.includes('pin-roots=true') && line?.Cid?.['/'] === root.toString() && !line.PinErrorMsg) pinned.add(root.toString());
    return reply;
  };
  let t = 0;
  const tmp = await mkdtemp(join(tmpdir(), 'atlas-test-'));
  const deps = { fetch, rpc, gateways: [G], deadlineMs: 60_000, sleep: async (ms) => (t += ms), now: () => t, log() {}, tmp };
  return { index, shard, property, tables, part, fetched, calls, deps, tmp, G, G2, pinned };
}

test('transferArchive pins a DataGroupIndex and imports its packed shard', async () => {
  const f = await fixture(undefined, true);
  await transferArchive(f.index.cid.toString(), f.deps);
  assert.ok(f.pinned.has(f.index.cid.toString()));
  assert.ok(f.calls.includes(`dag/import?pin-roots=false&stats=true root=${f.shard.cid} blocks=3`));
});

test('transferArchive imports the root block, each shard, then the root block pinned, and verifies the pin', async () => {
  const f = await fixture();
  await transferArchive(f.index.cid.toString(), f.deps);
  assert.deepEqual(f.calls, [
    `dag/import?pin-roots=false&stats=true root=${f.index.cid} blocks=1`,
    `dag/import?pin-roots=false&stats=true root=${f.shard.cid} blocks=3`,
    `dag/import?pin-roots=true&stats=true root=${f.index.cid} blocks=1`,
  ]);
  assert.deepEqual(f.fetched, [`${f.G}/ipfs/${f.index.cid}?format=raw`, `${f.G}/ipfs/${f.index.cid}/shards/0?format=car`]);
  assert.deepEqual(readdirSync(f.tmp), [], 'temp CAR deleted');
});

test('transferTables imports each part by path, then the tables block pinned (never the tables block first)', async () => {
  const f = await fixture();
  await transferTables(f.tables.cid.toString(), f.deps);
  assert.deepEqual(f.calls, [
    `dag/import?pin-roots=false&stats=true root=${f.part.cid} blocks=2`,
    `dag/import?pin-roots=true&stats=true root=${f.tables.cid} blocks=1`,
  ]);
  assert.deepEqual(readdirSync(f.tmp), []);
});

test('every gateway failing through the deadline is a TransferFailed naming each attempt', async () => {
  const f = await fixture();
  let tries = 0;
  const fetch = async () => (tries++, new Response('gateway timeout', { status: 504 }));
  await assert.rejects(transferArchive(f.index.cid.toString(), { ...f.deps, fetch, gateways: [f.G, f.G2] }), (e) => e instanceof TransferFailed && e.cid === f.index.cid.toString() && e.reason.includes(`${f.G}/ipfs/${f.index.cid}?format=raw: HTTP 504; ${f.G2}/ipfs/${f.index.cid}?format=raw: HTTP 504`) && e.reason.includes('not available from any gateway within 1 min'));
  assert.ok(tries > 2, 'retried the whole list before giving up');
  assert.deepEqual(f.calls, []);
});

test('a gateway that fails moves to the next; the answering gateway is logged', async () => {
  const f = await fixture();
  const fetch = async (url, init) => (url.startsWith(f.G + '/') ? new Response('', { status: 504 }) : f.deps.fetch(url, init));
  const log = [];
  await transferArchive(f.index.cid.toString(), { ...f.deps, fetch, gateways: [f.G, f.G2], log: (l) => log.push(l) });
  assert.equal(f.calls.length, 3);
  assert.ok(log.includes(`fetched ${f.G2}/ipfs/${f.index.cid}?format=raw`), log.join('\n'));
  assert.ok(log.includes(`fetched ${f.G2}/ipfs/${f.index.cid}/shards/0?format=car`), log.join('\n'));
});

test('a transient gateway error is retried, and a persistent RPC error is not a TransferFailed', async () => {
  const f = await fixture();
  let first = true;
  const flaky = async (url, init) => {
    if (first) {
      first = false;
      return new Response('', { status: 502 });
    }
    return f.deps.fetch(url, init);
  };
  await transferArchive(f.index.cid.toString(), { ...f.deps, fetch: flaky });
  assert.equal(f.calls.length, 3);

  const g = await fixture();
  await assert.rejects(transferArchive(g.index.cid.toString(), { ...g.deps, rpc: async () => { throw new Error('HTTP 401'); } }), (e) => !(e instanceof TransferFailed) && e.message === 'HTTP 401');
});

test('the log reports the distinct blocks and bytes copied per root', async () => {
  const f = await fixture();
  const log = [];
  await transferArchive(f.index.cid.toString(), { ...f.deps, log: (l) => log.push(l) });
  const total = f.index.bytes.length + f.shard.bytes.length + f.property.bytes.length;
  assert.ok(log.includes(`pinned ${f.index.cid}: 3 distinct blocks, ${total} bytes copied`), log.join('\n'));
});

test('an import that stores fewer blocks than the CAR carried is a TransferFailed', async () => {
  const f = await fixture((root, n) => [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n - 1, BlockBytesCount: 0 } }]);
  await assert.rejects(transferArchive(f.index.cid.toString(), f.deps), (e) => e instanceof TransferFailed && /stored 0 blocks, sent 1/.test(e.reason));
});

test('a pinned import that returns no root (Filebase on an incomplete DAG) is a TransferFailed; on an unpinned import it is an ordinary error', async () => {
  const f = await fixture((root, n, path) => (path.includes('pin-roots=true') ? [] : [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }]));
  await assert.rejects(transferArchive(f.index.cid.toString(), f.deps), (e) => e instanceof TransferFailed && /did not pin: the node returned no root; the copy is incomplete/.test(e.reason));
  const g = await fixture(() => []);
  await assert.rejects(transferArchive(g.index.cid.toString(), g.deps), (e) => !(e instanceof TransferFailed) && /the node returned no root/.test(e.message));
  const h = await fixture((root, n, path) => (path.includes('pin-roots=true') ? [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: 'missing block' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }] : [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }]));
  await assert.rejects(transferArchive(h.index.cid.toString(), h.deps), (e) => e instanceof TransferFailed && /missing block; the copy is incomplete/.test(e.reason));
});

test('a root that decodes but is not a CountyIndex is a TransferFailed', async () => {
  const f = await fixture();
  await assert.rejects(transferArchive(f.tables.cid.toString(), f.deps), (e) => e instanceof TransferFailed && e.reason === 'not a DataGroupIndex or CountyIndex block');
});

test('gatewayList reads ATLAS_GATEWAYS or the defaults', () => {
  assert.deepEqual(gatewayList({}), DEFAULT_GATEWAYS);
  assert.deepEqual(gatewayList({ ATLAS_GATEWAYS: '' }), DEFAULT_GATEWAYS, 'an empty secret counts as unset');
  assert.deepEqual(gatewayList({ ATLAS_GATEWAYS: ' https://a.test/, https://ipfs.filebase.io ' }), ['https://a.test', 'https://ipfs.filebase.io', 'https://trustless-gateway.link'], 'custom gateways go first, defaults follow');
});

test('fetchFromAny takes the first 2xx, skipping a 504, and throws listing every attempt when all fail', async () => {
  const seen = [];
  const fetch = async (url) => {
    seen.push(url);
    if (url.startsWith('https://a.test')) return new Response('', { status: 504 });
    if (url.startsWith('https://b.test')) return new Response('ok');
    throw new Error('unreachable');
  };
  const { res, url } = await fetchFromAny('bafy/x?format=raw', { gateways: ['https://a.test', 'https://b.test', 'https://c.test'], fetch });
  assert.equal(url, 'https://b.test/ipfs/bafy/x?format=raw');
  assert.equal(await res.text(), 'ok');
  assert.deepEqual(seen, ['https://a.test/ipfs/bafy/x?format=raw', 'https://b.test/ipfs/bafy/x?format=raw']);
  await assert.rejects(fetchFromAny('bafy/x', { gateways: ['https://a.test', 'https://c.test'], fetch }), { message: 'https://a.test/ipfs/bafy/x: HTTP 504; https://c.test/ipfs/bafy/x: unreachable' });
});

test('validateCar is clean only on exit 0 and strips browserslist noise from the report', () => {
  const run = (status, stdout) => () => ({ status, stdout, stderr: '' });
  assert.deepEqual(validateCar('x.car', 'e.csv', 'cli', run(0, 'Browserslist: data is old\n  lexicon errors: 0\n')), { ok: true, report: '  lexicon errors: 0' });
  assert.deepEqual(validateCar('x.car', 'e.csv', 'cli', run(1, '  lexicon errors: 25\n')), { ok: false, report: '  lexicon errors: 25' });
  assert.equal(validateCar('x.car', 'e.csv', 'cli', () => ({ status: null, error: new Error('spawn cli ENOENT') })).ok, false);
});

test('a group with car carries it to the transfer', () => {
  const head = [at(LEE, page({ groups: { county: group({ car: CID_C }) } }))];
  assert.deepEqual(planTransfers(head, null).targets.map((r) => r.car), [CID_C, undefined]);
  assert.deepEqual(planTransfers(head, null).targets.map((r) => r.archiveCar), [undefined, CID_C], 'the tables root knows the archive car, for a full tables CAR');
});

test('transferArchiveFromCar downloads the car file once, imports post-order pieces, then pins the root', async () => {
  const f = await fixture();
  const leafA = await block({ label: 'Seed', relationships: {}, n: 1 });
  const leafB = await block(new TextEncoder().encode('leaf'), raw);
  const property = await block({ label: 'Seed', relationships: { a: leafA.cid, b: leafB.cid } });
  const shard0 = await block({ properties: [{ property_cid: property.cid, data_groups: {} }] });
  const shard1 = await block({ properties: [{ property_cid: leafA.cid, data_groups: {} }] });
  const index = await block({ label: 'CountyIndex', properties: 2, shards: [shard0.cid, shard1.cid], version: 1 });
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const file = await car(index.cid, [index, shard0, property, leafA, leafB, shard1]);
  const fetched = [];
  const order = [];
  const rpc = async (path, { body } = {}) => {
    if (path.startsWith('pin/ls')) return [{ Keys: f.calls.some((c) => c.startsWith('dag/import?pin-roots=true')) ? { [index.cid.toString()]: { Type: 'recursive' } } : {} }];
    const reader = await CarReader.fromBytes(new Uint8Array(await body.get('file').arrayBuffer()));
    let n = 0;
    for await (const b of reader.blocks()) (n++, order.push(b.cid.toString()));
    const [root] = await reader.getRoots();
    f.calls.push(`${path.split('&')[0]} root=${root} blocks=${n}`);
    return [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }];
  };
  const fetch = async (url) => (fetched.push(url), url === `${f.G}/ipfs/${CAR}` ? new Response(file) : new Response('no', { status: 404 }));
  await transferArchiveFromCar(index.cid.toString(), CAR, { ...f.deps, fetch, rpc, parallel: 1, pieceBytes: 1 });
  assert.deepEqual(fetched, [`${f.G}/ipfs/${CAR}`], 'one request');
  const at_ = (c) => order.indexOf(c.cid.toString());
  assert.ok(at_(leafA) < at_(property) && at_(leafB) < at_(property) && at_(property) < at_(shard0), 'every block is imported after the blocks it links to');
  assert.equal(order.filter((c) => c === leafA.cid.toString()).length, 1, 'a block two shards share is imported once when shards run one at a time');
  assert.equal(f.calls.at(-1), `dag/import?pin-roots=true root=${index.cid} blocks=1`);
  assert.equal(f.calls.length, 6, f.calls.join('\n'));
  assert.deepEqual(readdirSync(f.tmp), [], 'temp CAR deleted');
});

test('shards in parallel never import a piece linking a block that is only queued elsewhere (Filebase holds such imports)', async () => {
  const f = await fixture();
  const shared = await block({ label: 'Seed', relationships: {}, n: 2 });
  const shards = [];
  for (let k = 0; k < 4; k++) {
    const own = await block({ label: 'Seed', relationships: { s: shared.cid }, k });
    shards.push({ own, shard: await block({ properties: [{ property_cid: own.cid, data_groups: {} }] }) });
  }
  const index = await block({ label: 'CountyIndex', properties: 4, shards: shards.map((s) => s.shard.cid), version: 1 });
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const file = await car(index.cid, [index, shared, ...shards.flatMap((s) => [s.own, s.shard])]);
  const stored = new Set();
  const hung = [];
  const paths = [];
  const rpc = async (path, { body } = {}) => {
    paths.push(path);
    if (path.startsWith('pin/ls')) return [{ Keys: stored.has(index.cid.toString()) ? { [index.cid.toString()]: { Type: 'recursive' } } : {} }];
    const reader = await CarReader.fromBytes(new Uint8Array(await body.get('file').arrayBuffer()));
    const here = [];
    for await (const b of reader.blocks()) here.push(b);
    await new Promise((r) => setTimeout(r, 5)); // imports overlap
    const inCar = new Set(here.map((b) => b.cid.toString()));
    for (const b of here) {
      if (b.cid.code !== dagJson.code) continue;
      const links = JSON.stringify(dagJson.decode(b.bytes)).match(/"\/":"(ba[a-z0-9]+)"/g) ?? [];
      for (const l of links.map((x) => x.split('"')[3])) if (!inCar.has(l) && !stored.has(l)) throw (hung.push(l), new Error(`import would hang: ${b.cid} links missing ${l}`));
    }
    for (const b of here) stored.add(b.cid.toString());
    const [root] = await reader.getRoots();
    return [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: here.length, BlockBytesCount: 0 } }];
  };
  const fetch = async (url) => (url === `${f.G}/ipfs/${CAR}` ? new Response(file) : new Response('no', { status: 404 }));
  await transferArchiveFromCar(index.cid.toString(), CAR, { ...f.deps, fetch, rpc, parallel: 4, pieceBytes: 1, sleep: async () => {} });
  assert.deepEqual(hung, [], 'no import linked a block the bucket lacked');
  assert.ok(!paths.some((p) => p.startsWith('block/get')), 'no block/get presence check unless ATLAS_SKIP_STORED_SHARDS=1');
  assert.ok(stored.has(index.cid.toString()) && stored.has(shared.cid.toString()));
});

test('a re-run skips shards whose root the bucket already holds and gives the pinned import the pin timeout', async () => {
  const f = await fixture();
  const a = await block({ label: 'Seed', relationships: {}, n: 7 });
  const b = await block({ label: 'Seed', relationships: {}, n: 8 });
  const shard0 = await block({ properties: [{ property_cid: a.cid, data_groups: {} }] });
  const shard1 = await block({ properties: [{ property_cid: b.cid, data_groups: {} }] });
  const index = await block({ label: 'CountyIndex', properties: 2, shards: [shard0.cid, shard1.cid], version: 1 });
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const file = await car(index.cid, [index, shard0, a, shard1, b]);
  const imported = [];
  const timeouts = [];
  const rpc = async (path, { body, timeoutMs } = {}) => {
    if (path.startsWith('pin/ls')) return [{ Keys: timeouts.length ? { [index.cid.toString()]: { Type: 'recursive' } } : {} }];
    if (path.startsWith('block/get')) {
      if (path.includes(shard0.cid.toString())) return [{}];
      throw new Error('The operation was aborted');
    }
    const reader = await CarReader.fromBytes(new Uint8Array(await body.get('file').arrayBuffer()));
    let n = 0;
    for await (const blk of reader.blocks()) (n++, imported.push(blk.cid.toString()));
    const [root] = await reader.getRoots();
    if (path.includes('pin-roots=true')) timeouts.push(timeoutMs);
    return [{ Root: { Cid: { '/': root.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }];
  };
  const fetch = async (url) => (url === `${f.G}/ipfs/${CAR}` ? new Response(file) : new Response('no', { status: 404 }));
  await transferArchiveFromCar(index.cid.toString(), CAR, { ...f.deps, fetch, rpc, parallel: 2, pieceBytes: 1, pinMs: 123, skipStored: true });
  assert.ok(!imported.includes(shard0.cid.toString()) && !imported.includes(a.cid.toString()), 'shard 0 skipped');
  assert.ok(imported.includes(shard1.cid.toString()) && imported.includes(b.cid.toString()), 'shard 1 sent');
  assert.deepEqual(timeouts, [123]);
});

test('a car file that is not a CAR, or a root block that does not decode, is the publication\'s fault: a TransferFailed', async () => {
  const f = await fixture();
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const garbage = async () => new Response(new TextEncoder().encode('<html>not a car</html>'));
  await assert.rejects(transferArchiveFromCar(f.index.cid.toString(), CAR, { ...f.deps, fetch: garbage }), (e) => e instanceof TransferFailed && /is not a readable CAR/.test(e.reason));
  assert.deepEqual(readdirSync(f.tmp), [], 'and the download is removed');
  // A raw block where dag-json is expected: it hashes to its CID, so it will never decode.
  const notJson = await block(new TextEncoder().encode('\x00\x01 not json'), raw);
  await assert.rejects(transferArchive(notJson.cid.toString(), { ...f.deps, fetch: async () => new Response(notJson.bytes) }), (e) => e instanceof TransferFailed && /is not dag-json/.test(e.reason));
});

test('a car file that lacks a block is a TransferFailed', async () => {
  const f = await fixture();
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const file = await car(f.index.cid, [f.index, f.shard]);
  const fetch = async (url) => (url.endsWith(CAR) ? new Response(file) : new Response('no', { status: 404 }));
  await assert.rejects(transferArchiveFromCar(f.index.cid.toString(), CAR, { ...f.deps, fetch }), (e) => e instanceof TransferFailed && /missing block/.test(e.reason));
});

test('a root pin/ls already lists is not imported pinned again (a pin a timed-out run left behind)', async () => {
  const f = await fixture();
  f.pinned.add(f.index.cid.toString());
  const log = [];
  await transferArchive(f.index.cid.toString(), { ...f.deps, log: (l) => log.push(l) });
  assert.deepEqual(f.calls, [
    `dag/import?pin-roots=false&stats=true root=${f.index.cid} blocks=1`,
    `dag/import?pin-roots=false&stats=true root=${f.shard.cid} blocks=3`,
  ]);
  assert.ok(log.includes(`${f.index.cid} is already pinned recursively; no pinned import needed`));
});

/** A clock for the pin tests: `sleep` moves it, and so may a fake request. */
const clocked = () => {
  const c = { t: 0 };
  c.now = () => c.t;
  c.sleep = async (ms) => {
    c.t += ms;
  };
  return c;
};

test('a pinned import that ends at the Filebase proxy after a while is not re-sent; pin/ls is watched until the pin appears', async () => {
  const f = await fixture();
  const root = f.index.cid.toString();
  const c = clocked();
  let polls = 0;
  const rpc = async (path, opts) => {
    if (path.startsWith('pin/ls')) return [{ Keys: path.includes(root) && ++polls > 4 ? { [root]: { Type: 'recursive' } } : {} }];
    if (path.includes('pin-roots=true')) {
      await f.deps.rpc(path, opts); // recorded, like the request Filebase received
      c.t += 60 * 60_000;
      throw new Error('dag/import: HTTP 504 <html><head><title>504 Gateway Time-out</title></head>');
    }
    return f.deps.rpc(path, opts);
  };
  const log = [];
  await transferArchive(root, { ...f.deps, ...c, rpc, pinMs: 180 * 60_000, pinPollMs: 60_000, log: (l) => log.push(l) });
  assert.equal(f.calls.filter((call) => call.includes('pin-roots=true')).length, 1, 'the pinned import is sent once');
  assert.ok(log.some((l) => /pinned import of .* ended at the Filebase proxy \(dag\/import: HTTP 504 .*watching pin\/ls for up to 180 min/.test(l)));
  assert.ok(polls >= 5);
});

test('Santa Clara\'s tables pin: a 502 after 56 minutes is watched, not re-sent five times into resets', async () => {
  const f = await fixture();
  const root = f.tables.cid.toString();
  const c = clocked();
  let sends = 0;
  const rpc = async (path, opts) => {
    if (path.startsWith('pin/ls')) return [{ Keys: path.includes(root) && c.t > 90 * 60_000 ? { [root]: { Type: 'recursive' } } : {} }];
    if (path.includes('pin-roots=true')) {
      sends++;
      c.t += 56 * 60_000;
      throw new Error('dag/import: HTTP 502 <html><head><title>502 Bad Gateway</title></head>');
    }
    return f.deps.rpc(path, opts);
  };
  await transferTables(root, { ...f.deps, ...c, rpc, pinMs: 180 * 60_000, pinPollMs: 60_000 });
  assert.equal(sends, 1);
});

test('a pinned import dropped at once (socket hang up) is sent again with backoff, watching pin/ls meanwhile', async () => {
  const f = await fixture();
  const root = f.index.cid.toString();
  const c = clocked();
  const sentAt = [];
  const rpc = async (path, opts) => {
    if (path.includes('pin-roots=true')) {
      sentAt.push(c.t);
      if (sentAt.length < 3) throw new Error('socket hang up');
    }
    return f.deps.rpc(path, opts);
  };
  await transferArchive(root, { ...f.deps, ...c, rpc, pinMs: 180 * 60_000, pinPollMs: 60_000 });
  assert.equal(sentAt.length, 3);
  assert.ok(sentAt[1] - sentAt[0] >= 60_000 && sentAt[2] - sentAt[1] >= 2 * 60_000, `backoff between sends: ${sentAt}`);
  assert.ok(f.pinned.has(root));
});

test('a root pin/ls lists while its pinned import is still waiting is done without waiting for the import', async () => {
  const f = await fixture();
  const root = f.index.cid.toString();
  let polls = 0;
  let aborted = false;
  const rpc = async (path, opts) => {
    if (path.startsWith('pin/ls')) return [{ Keys: ++polls > 3 ? { [root]: { Type: 'recursive' } } : {} }];
    if (path.includes('pin-roots=true')) return new Promise((_, reject) => opts.signal.addEventListener('abort', () => ((aborted = true), reject(opts.signal.reason))));
    return f.deps.rpc(path, opts);
  };
  const log = [];
  await transferArchive(root, { ...f.deps, rpc, pinPollMs: 60_000, log: (l) => log.push(l) });
  assert.ok(log.includes(`${root} is listed as pinned recursively while the pinned import was still waiting`));
  assert.ok(aborted, 'the waiting import is let go');
});

test('a pin that never appears defers the root (an ordinary error, never a TransferFailed), by the process deadline at the latest', async () => {
  const f = await fixture();
  const c = clocked();
  const rpc = async (path, opts) => {
    if (path.startsWith('pin/ls')) return [{ Keys: {} }];
    if (path.includes('pin-roots=true')) {
      c.t += 60 * 60_000;
      throw new Error('dag/import: HTTP 504 Gateway Time-out');
    }
    return f.deps.rpc(path, opts);
  };
  await assert.rejects(
    transferArchive(f.index.cid.toString(), { ...f.deps, ...c, rpc, pinMs: 180 * 60_000, pinPollMs: 5 * 60_000, deadline: 90 * 60_000 }),
    (e) => !(e instanceof TransferFailed) && /was not pinned within 90 min of its pinned import; everything under it is stored/.test(e.message),
  );
  assert.ok(c.t >= 90 * 60_000 && c.t < 100 * 60_000, `stopped at the deadline (${c.t / 60_000} min)`);
});

test('the shards Filebase confirmed are recorded, skipped by the next attempt, and the record dropped once pinned', async () => {
  const f = await fixture();
  const a = await block({ label: 'Seed', relationships: {}, n: 7 });
  const b = await block({ label: 'Seed', relationships: {}, n: 8 });
  const shard0 = await block({ properties: [{ property_cid: a.cid, data_groups: {} }] });
  const shard1 = await block({ properties: [{ property_cid: b.cid, data_groups: {} }] });
  const index = await block({ label: 'CountyIndex', properties: 2, shards: [shard0.cid, shard1.cid], version: 1 });
  const root = index.cid.toString();
  const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
  const file = await car(index.cid, [index, shard0, a, shard1, b]);
  const progressDir = await mkdtemp(join(tmpdir(), 'atlas-progress-'));
  let imported = [];
  let pinReply = 'timeout';
  const rpc = async (path, { body } = {}) => {
    if (path.startsWith('pin/ls')) return [{ Keys: pinReply === 'pin' && imported.includes(root) ? { [root]: { Type: 'recursive' } } : {} }];
    const reader = await CarReader.fromBytes(new Uint8Array(await body.get('file').arrayBuffer()));
    let n = 0;
    for await (const blk of reader.blocks()) (n++, imported.push(blk.cid.toString()));
    const [r] = await reader.getRoots();
    if (path.includes('pin-roots=true')) {
      if (pinReply === 'timeout') throw new Error('dag/import: HTTP 504 Gateway Time-out');
      if (pinReply === 'incomplete') return [];
    }
    return [{ Root: { Cid: { '/': r.toString() }, PinErrorMsg: '' } }, { Stats: { BlockCount: n, BlockBytesCount: 0 } }];
  };
  const fetch = async (url) => (url === `${f.G}/ipfs/${CAR}` ? new Response(file) : new Response('no', { status: 404 }));
  const deps = { ...f.deps, fetch, rpc, parallel: 2, pieceBytes: 1, pinMs: 10 * 60_000, pinPollMs: 60_000, progressDir };
  // 1. Every shard stored, the pin does not show in time: deferred, the shards recorded.
  await assert.rejects(transferArchiveFromCar(root, CAR, deps), (e) => !(e instanceof TransferFailed));
  assert.deepEqual(JSON.parse(readFileSync(join(progressDir, `${root}.json`), 'utf8')).sort(), [shard0.cid.toString(), shard1.cid.toString()].sort());
  // 2. The next attempt sends no shard again; the DAG turns out incomplete: deferred, not withdrawn, record dropped.
  imported = [];
  pinReply = 'incomplete';
  await assert.rejects(transferArchiveFromCar(root, CAR, deps), (e) => !(e instanceof TransferFailed) && /after skipping 2 piece\(s\) taken to be in the bucket already; the next attempt sends every piece/.test(e.message));
  assert.deepEqual(imported, [root], 'only the root block was sent');
  assert.deepEqual(readdirSync(progressDir), []);
  // 3. With no record, every shard is sent and the root pinned.
  imported = [];
  pinReply = 'pin';
  await transferArchiveFromCar(root, CAR, deps);
  assert.ok(imported.includes(shard0.cid.toString()) && imported.includes(shard1.cid.toString()));
  assert.deepEqual(readdirSync(progressDir), [], 'nothing left to resume');
});

test('the workflow plans one job per group, and each job transfers its own group only', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  assert.deepEqual(planGroups(pages, null, {}), [
    { group: `${LEE}#county`, name: 'FL/lee county', first: CID_A },
    { group: `${FULTON}#county`, name: 'GA/fulton county', first: CID_C },
  ]);
  assert.deepEqual(planGroups(pages, indexOf(page(), fulton()), {}), [], 'nothing owed, no job');
  const { done, transfer } = transferring({ [CID_C]: new TransferFailed(CID_C, 'not available from any gateway') });
  const held = await runTransfers(pages, null, { group: `${FULTON}#county` }, { transfer, down: async () => undefined, ...quiet });
  assert.deepEqual(done, []);
  assert.deepEqual(holds({ held }), ['withdrawn GA/fulton county']);
});

test('the holds of a run\'s group jobs are settled as one run would: one withdrawal, then the collisions', async () => {
  const pages = [at(LEE, page()), at(FULTON, fulton())];
  const fail = (path, p) => ({ ...heldGroup(path, p, 'county'), reason: 'not available from any gateway' });
  // Each job withdrew its own group; they arrive in any order.
  const held = settleHolds(pages, null, [fail(FULTON, fulton()), fail(LEE, page())], {}, () => {});
  assert.deepEqual(holds({ held }), ['withdrawn FL/lee county', 'deferred GA/fulton county']);
  assert.match(held[1].reason, /not withdrawn: this run already withdrew a publication/);
  // fulton claims lee's archive root later; lee's job failed, so fulton is not withdrawn for it, and lee's withdrawal stands.
  const claim = [at(LEE, page()), at(FULTON, fulton({ county: group({ cid: CID_A, tables: CID_D }) }))];
  assert.deepEqual(holds({ held: settleHolds(claim, null, [fail(LEE, page())], { claimed: (path) => (path === LEE ? 1 : 2) }, () => {}) }), ['withdrawn FL/lee county']);
  // When lee went through, fulton's claim is withdrawn.
  assert.deepEqual(holds({ held: settleHolds(claim, null, [], { claimed: (path) => (path === LEE ? 1 : 2) }, () => {}) }), ['withdrawn GA/fulton county']);
});

// ---- S3 import (ATLAS_PIN_VIA=s3): a fake Filebase S3 endpoint pins the root of an import=car object

/** The transfer fixture wired to a fake S3 endpoint whose pins pin/ls reports. */
async function s3Fixture(s3Options) {
  const f = await fixture();
  const s3 = await fakeS3(s3Options);
  const fast = () => new Promise((r) => setTimeout(r, 1));
  const rpc = async (path) => {
    if (!path.startsWith('pin/ls')) throw new Error(`unexpected RPC call ${path}`);
    const arg = new URL(`x:?${path.split('?')[1]}`).searchParams.get('arg');
    return [{ Keys: s3.pinned.has(arg) ? { [arg]: { Type: 'recursive' } } : {} }];
  };
  const logs = [];
  const deps = { ...f.deps, rpc, sleep: fast, now: Date.now, pinPollMs: 1, s3: s3Client({ endpoint: s3.url, accessKey: 'AK', secretKey: 'SK', sleep: fast }), s3PartBytes: 64, bucket: 'elephant-atlas', log: (m) => logs.push(m) };
  const target = (kind, cid, extra = {}) => ({ county: 'FL/lee', group: 'county', key: `county.${kind === 'tables' ? 'tables' : 'cid'}`, kind, cid: cid.toString(), ...extra });
  return { ...f, s3, deps, logs, target };
}

const carOf = async (bytes) => {
  const reader = await CarReader.fromBytes(new Uint8Array(bytes));
  const blocks = [];
  for await (const b of reader.blocks()) blocks.push(b.cid.toString());
  return { roots: (await reader.getRoots()).map(String), blocks };
};

test('an archive is built into one CAR from the gateways and uploaded with import=car (multipart), then pin/ls must list it', async () => {
  const f = await s3Fixture();
  try {
    const t = f.target('archive', f.index.cid);
    await transferArchiveViaS3(t, f.deps);
    const key = `import/FL-lee-county-${f.index.cid}.car`;
    assert.equal(carKey(t), key);
    const obj = f.s3.objects.get(`elephant-atlas/${key}`);
    assert.ok(obj, f.logs.join('\n'));
    assert.equal(obj.metadata.import, 'car');
    assert.equal(obj.metadata['atlas-root'], f.index.cid.toString());
    const { roots, blocks } = await carOf(obj.body);
    assert.deepEqual(roots, [f.index.cid.toString()]);
    assert.deepEqual(blocks.sort(), [f.index, f.shard, f.property].map((b) => b.cid.toString()).sort(), 'every block once');
    assert.ok(f.s3.requests.some((r) => r.op === 'CreateMultipartUpload' && r.metadata.import === 'car'), 'multipart, metadata on the create');
    assert.ok(f.s3.pinned.has(f.index.cid.toString()));
    assert.deepEqual(readdirSync(f.tmp), [], 'temp files deleted');
  } finally {
    await f.s3.close();
  }
});

test('an archive with car is uploaded from its car file as it is, after proving the file holds the whole DAG', async () => {
  const f = await s3Fixture();
  try {
    const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
    const file = await car(f.index.cid, [f.index, f.shard, f.property]);
    const fetched = [];
    const fetch = async (url) => (fetched.push(url), url === `${f.G}/ipfs/${CAR}` ? new Response(file) : new Response('no', { status: 404 }));
    await transferArchiveViaS3(f.target('archive', f.index.cid, { car: CAR }), { ...f.deps, fetch });
    assert.deepEqual(fetched, [`${f.G}/ipfs/${CAR}`], 'one request');
    assert.deepEqual(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-${f.index.cid}.car`).body, file);
    assert.ok(f.s3.pinned.has(f.index.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('a car file that lacks a block, or a gateway block that does not hash, is the publication\'s fault and nothing is uploaded', async () => {
  const f = await s3Fixture();
  try {
    const CAR = 'bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi';
    const partial = await car(f.index.cid, [f.index, f.shard]);
    const fetch = async () => new Response(partial);
    await assert.rejects(transferArchiveViaS3(f.target('archive', f.index.cid, { car: CAR }), { ...f.deps, fetch }), (e) => e instanceof TransferFailed && /missing block/.test(e.reason));
    const forged = { cid: f.property.cid, bytes: new TextEncoder().encode('{"label":"forged"}') };
    const routes = { [`${f.G}/ipfs/${f.index.cid}?format=raw`]: () => new Response(f.index.bytes), [`${f.G}/ipfs/${f.index.cid}/shards/0?format=car`]: async () => new Response(await car(f.shard.cid, [f.index, f.shard, forged])) };
    await assert.rejects(transferArchiveViaS3(f.target('archive', f.index.cid), { ...f.deps, fetch: async (url) => routes[url]?.() ?? new Response('no', { status: 404 }) }), (e) => e instanceof TransferFailed && /does not hash/.test(e.reason));
    assert.equal(f.s3.requests.filter((r) => r.op !== 'HeadObject').length, 0, 'nothing uploaded');
    assert.deepEqual(readdirSync(f.tmp), []);
  } finally {
    await f.s3.close();
  }
});

test('with tablesCar parts, tables go up as one CAR of the tables block and its parts, the archive left to the pin the bucket has', async () => {
  const f = await s3Fixture({ pins: (root, blocks) => (blocks.has(root) ? 'pinned' : 'failed') });
  try {
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts' });
    const obj = f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`);
    const { roots, blocks } = await carOf(obj.body);
    assert.deepEqual(roots, [f.tables.cid.toString()]);
    assert.deepEqual(blocks.sort(), [f.tables, f.part].map((b) => b.cid.toString()).sort());
    assert.equal(obj.metadata.import, 'car');
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
    assert.equal(f.s3.requests.filter((r) => r.op === 'PutObject' || r.op === 'CompleteMultipartUpload').length, 1, 'one upload');
  } finally {
    await f.s3.close();
  }
});

test('tables that do not pin from their parts alone are sent again with the archive\'s blocks, as a complete DAG', async () => {
  // Like a Filebase that pins an import=car object only when the CAR carries every block under its root.
  const all = async (f) => new Set([f.index, f.shard, f.property, f.tables, f.part].map((b) => b.cid.toString()));
  const f = await s3Fixture({ pins: (root, blocks) => ([...wanted].every((c) => blocks.has(c)) ? 'pinned' : 'failed') });
  const wanted = await all(f);
  try {
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', tablesPinMs: 60_000 });
    const partsOnly = f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`);
    assert.equal(partsOnly.metadata['pinning-status'], 'failed');
    const full = f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-full-${f.tables.cid}.car`);
    const { roots, blocks } = await carOf(full.body);
    assert.deepEqual(roots, [f.tables.cid.toString()]);
    assert.deepEqual(blocks.sort(), [...wanted].sort(), 'tables, parts and the archive, each once');
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
    assert.match(f.logs.join('\n'), /did not pin from its parts alone \(Filebase could not pin/);
    assert.deepEqual(readdirSync(f.tmp), []);
  } finally {
    await f.s3.close();
  }
});

test('by default the tables CAR carries the archive\'s blocks too and is the only upload', async () => {
  // Filebase pins an import=car object only when the CAR carries every block under its root (Filebase support, 2026-11-13).
  const f = await s3Fixture({ pins: (root, blocks) => ([...wanted].every((c) => blocks.has(c)) ? 'pinned' : 'failed') });
  const wanted = new Set([f.index, f.shard, f.property, f.tables, f.part].map((b) => b.cid.toString()));
  try {
    await transferTablesViaS3(f.target('tables', f.tables.cid), f.deps);
    assert.equal(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`), undefined, 'no parts-only upload');
    const full = f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-full-${f.tables.cid}.car`);
    const { roots, blocks } = await carOf(full.body);
    assert.deepEqual(roots, [f.tables.cid.toString()]);
    assert.deepEqual(blocks.sort(), [...wanted].sort(), 'tables, parts and the archive, each once');
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
    assert.equal(f.s3.requests.filter((r) => r.op === 'PutObject' || r.op === 'CompleteMultipartUpload').length, 1, 'one upload');
  } finally {
    await f.s3.close();
  }
});

/** A gateway response that sends a few bytes of its body, then drops the connection like undici ("terminated"). */
const dropping = () =>
  new Response(
    new ReadableStream({
      start(c) {
        c.enqueue(new Uint8Array([0x3a, 0xa2, 0x65]));
        c.error(new TypeError('terminated'));
      },
    }),
  );

test('a part download whose body the gateway drops midway is retried from the start, and the tables still pin', async () => {
  const f = await s3Fixture();
  try {
    const partUrl = `${f.G}/ipfs/${f.tables.cid}/tables/address/parts/0/cid?format=car`;
    const byCid = `${f.G}/ipfs/${f.part.cid}?format=car`;
    const asked = [];
    const fetch = async (url, init) => ([partUrl, byCid].includes(url) && asked.push(url) === 1 ? dropping() : f.deps.fetch(url, init));
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', fetch });
    assert.deepEqual(asked, [partUrl, byCid], 'the part was requested again after the drop, by its own CID');
    assert.match(f.logs.join('\n'), new RegExp(`/ipfs/${f.tables.cid}/tables/address/parts/0/cid: download dropped \\(terminated\\); retry 1/4`));
    const { blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`).body);
    assert.deepEqual(blocks.sort(), [f.tables, f.part].map((b) => b.cid.toString()).sort(), 'the retried part is in the CAR once');
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('a part whose export by path the gateway drops every time is taken from its export by CID, and the tables still pin', async () => {
  const f = await s3Fixture();
  try {
    const partUrl = `${f.G}/ipfs/${f.tables.cid}/tables/address/parts/0/cid?format=car`;
    let asked = 0;
    const fetch = async (url, init) => (url === partUrl ? (asked++, dropping()) : f.deps.fetch(url, init));
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', fetch });
    assert.equal(asked, 1, 'the retry asked for the export by CID, not the same path again');
    assert.match(f.logs.join('\n'), new RegExp(`fetched ${f.G}/ipfs/${f.part.cid}\\?format=car`));
    const { blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`).body);
    assert.deepEqual(blocks.sort(), [f.tables, f.part].map((b) => b.cid.toString()).sort());
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
    assert.deepEqual(readdirSync(f.tmp), []);
  } finally {
    await f.s3.close();
  }
});

/** The gateway's real response for `url` with its first block's head overwritten, so the CAR does not decode. */
const garbled = async (fetch, url, init) => {
  const bytes = new Uint8Array(await (await fetch(url, init)).arrayBuffer());
  const header = bytes[0] + 1; // these CARs' header length fits one varint byte
  bytes[header + 1] = 0x0a; // after the block's length varint
  return new Response(bytes);
};

test('a part one gateway serves unreadable every time is taken from the next gateway', async () => {
  const f = await s3Fixture();
  try {
    const G2 = 'https://gw2.test';
    const part = `/ipfs/${f.tables.cid}/tables/address/parts/0/cid?format=car`;
    const asked = [];
    const fetch = async (url, init) => {
      if (![part, `/ipfs/${f.part.cid}?format=car`].some((p) => String(url).endsWith(p))) return f.deps.fetch(String(url).replace(G2, f.G), init);
      asked.push(new URL(url).origin);
      return String(url).startsWith(f.G) ? garbled(f.deps.fetch, url, init) : f.deps.fetch(String(url).replace(G2, f.G), init);
    };
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, gateways: [f.G, G2], tablesCar: 'parts', fetch });
    assert.deepEqual(asked, [f.G, G2], 'the retry went to the second gateway, not the first again');
    assert.equal(f.logs.filter((l) => /download dropped \(.+\); retry 1\/4/.test(l)).length, 1, 'one unreadable download, then the other gateway');
    const { blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`).body);
    assert.deepEqual(blocks.sort(), [f.tables, f.part].map((b) => b.cid.toString()).sort());
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

/** The gateway's real response for `url`, cut off mid-block and ended cleanly (no stream error). */
const truncated = async (fetch, url, init) => {
  const bytes = new Uint8Array(await (await fetch(url, init)).arrayBuffer());
  return new Response(bytes.slice(0, bytes.length - 5));
};

test('a part download the gateway ends early without an error is read through, retried, and the tables still pin', async () => {
  const f = await s3Fixture();
  try {
    const partUrl = `${f.G}/ipfs/${f.tables.cid}/tables/address/parts/0/cid?format=car`;
    const byCid = `${f.G}/ipfs/${f.part.cid}?format=car`;
    const asked = [];
    const fetch = async (url, init) => ([partUrl, byCid].includes(url) && asked.push(url) === 1 ? truncated(f.deps.fetch, url, init) : f.deps.fetch(url, init));
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', fetch });
    assert.deepEqual(asked, [partUrl, byCid], 'the cut-off part was requested again, by its own CID');
    assert.match(f.logs.join('\n'), new RegExp(`/ipfs/${f.tables.cid}/tables/address/parts/0/cid: download dropped \\(Unexpected end of data\\); retry 1/4`));
    const { blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`).body);
    assert.deepEqual(blocks.sort(), [f.tables, f.part].map((b) => b.cid.toString()).sort(), 'the retried part is in the CAR once');
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('a shard export Filebase serves cut off with its error trailer by path and by CID is completed from the exports of the subtrees it lacks', async () => {
  const f = await s3Fixture();
  try {
    const shardUrl = `${f.G}/ipfs/${f.index.cid}/shards/0?format=car`;
    // What Filebase's cache returns: the export up to the shard block, then the error as text.
    const head = await car(f.shard.cid, [f.index, f.shard]);
    const poisoned = () => new Response(Buffer.concat([Buffer.from(head), Buffer.from('\n\n[Gateway Error: CAR stream truncated, response is incomplete]')]));
    const asked = [];
    const fetch = async (url, init) => {
      if (url === shardUrl || url === `${f.G}/ipfs/${f.shard.cid}?format=car`) return poisoned();
      if (url === `${f.G}/ipfs/${f.property.cid}?format=car`) return (asked.push(url), new Response(await car(f.property.cid, [f.property])));
      return f.deps.fetch(url, init);
    };
    await transferArchiveViaS3(f.target('archive', f.index.cid), { ...f.deps, fetch });
    assert.equal(f.logs.filter((l) => /download dropped \(Unexpected CID version \(10\)\)/.test(l)).length, 4, f.logs.join('\n'));
    assert.equal(asked.length, 1, 'only the subtree the export lacked was exported again, by its own CID');
    const { blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-${f.index.cid}.car`).body);
    assert.deepEqual(blocks.sort(), [f.index, f.shard, f.property].map((b) => b.cid.toString()).sort(), 'every block once');
    assert.ok(f.s3.pinned.has(f.index.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('tables whose parts-only upload is still unanswered when the tables pin window ends are sent again as the full CAR', async () => {
  // The CompleteMultipartUpload of the parts-only CAR is held (Filebase waiting on a pin that never
  // comes); it ends in an AbortError from its own completeTimeoutMs, which is "did not pin", not a cancelled run.
  const partsOnly = (key) => !key.includes('-tables-full-');
  const f = await s3Fixture({ respond: ({ op, key }) => (op === 'CompleteMultipartUpload' && partsOnly(key) ? { hold: true } : undefined) });
  try {
    await transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', tablesPinMs: 300 });
    const completes = f.s3.requests.filter((r) => r.op === 'CompleteMultipartUpload').map((r) => r.key);
    assert.deepEqual(completes, [`import/FL-lee-county-tables-${f.tables.cid}.car`, `import/FL-lee-county-tables-full-${f.tables.cid}.car`]);
    assert.equal(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-${f.tables.cid}.car`), undefined, 'the parts-only CAR was never stored');
    const { roots, blocks } = await carOf(f.s3.objects.get(`elephant-atlas/import/FL-lee-county-tables-full-${f.tables.cid}.car`).body);
    assert.deepEqual(roots, [f.tables.cid.toString()]);
    assert.deepEqual(blocks.sort(), [f.index, f.shard, f.property, f.tables, f.part].map((b) => b.cid.toString()).sort());
    assert.ok(f.s3.pinned.has(f.tables.cid.toString()));
    assert.match(f.logs.join('\n'), /did not pin from its parts alone .*; sending it again with the archive's blocks/);
    assert.deepEqual(readdirSync(f.tmp), []);
  } finally {
    await f.s3.close();
  }
});

test('a cancelled run (d.signal aborted) during the parts-only tables upload stops there, without the full-CAR fallback', async () => {
  const run = new AbortController();
  const f = await s3Fixture({
    respond: ({ op }) => {
      if (op !== 'CompleteMultipartUpload') return undefined;
      setTimeout(() => run.abort(), 20);
      return { hold: true };
    },
  });
  try {
    await assert.rejects(transferTablesViaS3(f.target('tables', f.tables.cid), { ...f.deps, tablesCar: 'parts', tablesPinMs: 300, signal: run.signal }), (e) => e.name === 'AbortError');
    assert.ok(run.signal.aborted);
    assert.ok(!f.s3.requests.some((r) => r.key.includes('-tables-full-')), 'no full CAR uploaded');
    assert.ok(!f.logs.some((l) => /did not pin from its parts alone/.test(l)));
    assert.ok(!f.s3.pinned.has(f.tables.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('an upload whose completion the proxy drops (504) or whose connection is cut, with the object stored, is not sent again; pin/ls is watched', async () => {
  for (const drop of [{ status: 504, after: true }, { reset: true, after: true }]) {
    const f = await s3Fixture({ respond: ({ op }) => (op === 'CompleteMultipartUpload' ? drop : undefined) });
    try {
      // Filebase pins the root only after the proxy has dropped the request.
      const rpc = async (path) => (f.logs.some((l) => /ended at the proxy/.test(l)) ? f.deps.rpc(path) : [{ Keys: {} }]);
      await transferArchiveViaS3(f.target('archive', f.index.cid), { ...f.deps, rpc });
      assert.equal(f.s3.requests.filter((r) => r.op === 'CreateMultipartUpload').length, 1, 'sent once');
      assert.match(f.logs.join('\n'), /ended at the proxy .* with the object stored; watching pin\/ls/);
      if (drop.status) assert.match(f.logs.join('\n'), /ended at the proxy .*HTTP 504/);
    } finally {
      await f.s3.close();
    }
  }
});

test('an error document in a 200 answer to CompleteMultipartUpload (Filebase ServiceUnavailable) completes the same upload again, not final', async () => {
  let refused = 0;
  const body = '<Error><Code>ServiceUnavailable</Code><Message>Upload temporarily unavailable. Please retry.</Message></Error>';
  const f = await s3Fixture({ respond: ({ op }) => (op === 'CompleteMultipartUpload' && refused++ === 0 ? { status: 200, body } : undefined) });
  try {
    await transferArchiveViaS3(f.target('archive', f.index.cid), f.deps);
    assert.equal(f.s3.requests.filter((r) => r.op === 'CreateMultipartUpload').length, 1, 'the parts are sent once');
    assert.equal(f.s3.requests.filter((r) => r.op === 'CompleteMultipartUpload').length, 2, 'the completion is sent twice');
    assert.ok(f.s3.pinned.has(f.index.cid.toString()));
  } finally {
    await f.s3.close();
  }
});

test('an error document in a 200 answer every time ends after 3 uploads as an ordinary error (deferred)', async () => {
  const body = '<Error><Code>ServiceUnavailable</Code><Message>Upload temporarily unavailable. Please retry.</Message></Error>';
  const f = await s3Fixture({ respond: ({ op }) => (op === 'CompleteMultipartUpload' ? { status: 200, body } : undefined) });
  try {
    await assert.rejects(transferArchiveViaS3(f.target('archive', f.index.cid), f.deps), (e) => !(e instanceof TransferFailed) && /S3 import of .* failed: S3 CompleteMultipartUpload: HTTP 200 ServiceUnavailable/.test(e.message));
    assert.equal(f.s3.requests.filter((r) => r.op === 'CreateMultipartUpload').length, 3, 'three uploads in all');
    assert.equal(f.s3.requests.filter((r) => r.op === 'CompleteMultipartUpload').length, 3 * 8, 'each upload completed 8 times');
  } finally {
    await f.s3.close();
  }
});

test('an object Filebase already imported as this root is not uploaded again; one that fails to pin is an ordinary error (deferred)', async () => {
  const f = await s3Fixture();
  try {
    const t = f.target('archive', f.index.cid);
    await transferArchiveViaS3(t, f.deps);
    const uploads = () => f.s3.requests.filter((r) => r.op === 'CreateMultipartUpload').length;
    f.s3.pinned.delete(f.index.cid.toString()); // pinned later than the upload, as Filebase may
    setTimeout(() => f.s3.pinned.add(f.index.cid.toString()), 20);
    await transferArchiveViaS3(t, f.deps);
    assert.equal(uploads(), 1, 'not uploaded again');
    assert.match(f.logs.join('\n'), /already holds .* not uploading it again/);
  } finally {
    await f.s3.close();
  }
  const g = await s3Fixture({ pins: () => 'failed' });
  try {
    await assert.rejects(transferArchiveViaS3(g.target('archive', g.index.cid), g.deps), (e) => !(e instanceof TransferFailed) && /Pinning-Status: failed/.test(e.message));
  } finally {
    await g.s3.close();
  }
  const h = await s3Fixture({ pins: () => 'pending' });
  try {
    const started = Date.now();
    await assert.rejects(transferArchiveViaS3(h.target('archive', h.index.cid), { ...h.deps, pinMs: 50 }), (e) => !(e instanceof TransferFailed) && /was not pinned within/.test(e.message));
    assert.ok(Date.now() - started < 5_000);
  } finally {
    await h.s3.close();
  }
});

test('KeySet holds more keys than one Set chunk, without duplicates, and copies like a Set', () => {
  const s = new KeySet(['a', 'b'], 3);
  for (const k of ['b', 'c', 'd', 'e', 'f', 'g', 'a', 'h']) s.add(k);
  assert.equal(s.size, 8);
  assert.equal(s.sets.length, 3, 'split over chunks of 3');
  assert.ok(['a', 'd', 'h'].every((k) => s.has(k)));
  assert.ok(!s.has('z'));
  const copy = new KeySet(s, 3);
  copy.add('z');
  assert.deepEqual([...copy], ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'z']);
  assert.equal(s.size, 8, 'the copy is separate');
});
