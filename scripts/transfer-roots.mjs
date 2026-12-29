#!/usr/bin/env node
// Transfer every published root the registry does not hold yet into the elephant-atlas bucket:
// the new roots of every group at HEAD whose cid or tables the committed index.json does not
// list. The index is written only after a transfer, so that is every publication still owed,
// including one whose own run was cancelled or superseded because several merges landed close
// together; a run started by one merge finishes the others too.
//
// How a root gets into the bucket: ATLAS_PIN_VIA=s3 (the default) builds one CAR file of the
// root's whole DAG and uploads it through Filebase's S3 endpoint with the object metadata
// import=car, which makes Filebase import the CAR and pin its root; pin/ls must then list it (see
// "S3 import" below). It replaced the RPC path after 2026-11-13, when roots whose every block had
// gone in by dag/import, followed by the pinned import of the root block, were never pinned (the
// Filebase pinning API had no record of them at all, not even a failed one), while every root
// uploaded as an import=car object was pinned within seconds of the upload. ATLAS_PIN_VIA=rpc
// keeps the RPC path below as a fallback.
//
// RPC path (ATLAS_PIN_VIA=rpc): each root is exported from
// the IPFS network as CAR through the gateway list (see gateways.mjs) and imported with dag/import, bounded piece by piece so a runner
// never holds a whole county: the root block alone (pin-roots=false), then one shard or one
// Parquet part at a time through a temp file, then the root block again with pin-roots=true
// so the recursive pin sees a complete DAG, verified with pin/ls. pin/add is never called:
// Filebase does not serve a bucket's inner blocks to nodes outside the owning account.
//
// The copy is proven complete before it counts: every dag/import must report exactly the
// blocks the CAR carried, the final pinned import must return the root with no pin error
// (Filebase returns nothing and pins nothing when a child is missing), and pin/ls must list
// the root recursively. Any of those failing is a publication failure.
//
// One group failing does not stop the run. A group whose roots did not all arrive is "held"
// and the run goes on with the other counties; the index step lists only what is pinned.
//   withdrawn  the publication itself is wrong (no gateway can serve a root, the copy is
//              incomplete, another group holds the root): the workflow takes it off main
//   deferred   anything that is not, or may not be, the publication's fault (credentials, RPC,
//              an outage, a published root that would not transfer again, another county's
//              publication in a --county run): it stays on main for the next run
// A failure is blamed on a publication with care, because being wrong costs its author hours:
//   - Only while the service works. After each failure, and once before the first transfer, a
//     root the registry already published must still be served by a gateway (bytes hashed) and
//     listed as pinned by Filebase (see `outage`). When it is not, nothing is withdrawn, the
//     failing group is deferred and so is everything after it, unattempted. An outage before
//     the first transfer exits 2 with nothing done.
//   - Once per run. That check cannot see the network failing to deliver content Filebase does
//     not hold yet, so several publications failing together prove nothing about any of them:
//     the first is withdrawn (what a run did when it handled one merge), the rest are deferred.
// Each root is transferred in a process of its own (see inChild), so one that exhausts the heap
// or hangs ends that process and is deferred like any other error, and the roots after it are
// still tried. A root gets at most ATLAS_ROOT_MINUTES (default 180) and the whole run
// ATLAS_RUN_MINUTES (default 300), after which what is left is deferred unattempted: the step
// ends inside the 6-hour job limit and the index step still runs. The child is told its deadline
// (ATLAS_DEADLINE), so a root still waiting for its pin at the end reports that instead of
// being killed without a result.
// The held groups are written to the file ATLAS_HELD as JSON and GITHUB_OUTPUT gets
// `withdrawn=<n>`. Exit 1 when anything was held. --all transfers every root on
// main again. --county ST/name transfers every root of that county again, and what the other
// counties are owed as usual (the run replaces theirs in the queue), but a transfer that fails
// withdraws only its own.
//
// The workflow runs one job per group (see publish.yml), in three modes of this script:
//   --plan            GITHUB_OUTPUT gets `matrix` (the groups with roots to transfer) and `count`
//   --group PATH#KEY  transfer that group's roots only; ATLAS_HELD gets that group's hold, unsettled
//   --settle DIR      merge the holds the group jobs left in DIR (*.json) as one run would have:
//                     one withdrawal per run, then the root collisions; write ATLAS_HELD and
//                     `withdrawn=<n>` for withdraw.mjs
// --all and --county mean the same in every mode.
//
// A run that ends early is cheap to repeat. A root pin/ls lists is skipped. Raw CountyTables
// still require a separate recursive pin for every distinct Parquet file they name. With
// ATLAS_PROGRESS_DIR set, every shard (or Parquet part) Filebase confirmed is recorded in
// <dir>/<root>.json and skipped by the next attempt (the workflow keeps the directory in the
// Actions cache); if the pinned import then finds the DAG incomplete, the record is dropped and
// the root deferred, never withdrawn, so the next attempt sends everything.
//
// A group with `car` (the archive as one CARv1 file, by its own CID) is copied from that file
// instead: one request downloads it, then the same pieces are cut locally and imported with the
// same checks (every block a piece names is in the file, each import stores exactly the blocks
// sent, the pinned root import and pin/ls prove the DAG complete). Pieces are cut in post-order,
// each block after the blocks it links to, at most ATLAS_PIECE_MB (default 8) each.
//
// TODO: unpin roots of withdrawn groups; nothing is unpinned yet.
import { spawn } from 'node:child_process';
import { appendFileSync, createReadStream, createWriteStream, mkdirSync, openAsBlob, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { mkdtemp, rm, unlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { CarBlockIterator, CarReader, CarWriter } from '@ipld/car';
import { decode } from '@ipld/dag-json';
import * as dagPb from '@ipld/dag-pb';
import { CID } from 'multiformats/cid';
import { sha256 } from 'multiformats/hashes/sha2';
import { createCarFile, openCar } from './car-file.mjs';
import { pinStatus, rpc as filebaseRpc } from './filebase.mjs';
import { isPackageList, packagesOf } from './packages.mjs';
import { isRawTables, tableParts } from './tables.mjs';
import { S3Error, filebaseS3 } from './s3.mjs';
import { DOWNLOAD_ATTEMPTS, dropBackoffMs, fetchFromAny, gatewayList, withGatewayToken } from './gateways.mjs';
import { claimOrder, groupsOf, heldFor, holdConflicts, holdOf, indexAt, isOwed, latestPublished, pagesAt, pool, publishedGroup, rootsOf, sleep } from './lib.mjs';

export class TransferFailed extends Error {
  constructor(cid, reason) {
    super(`transfer ${cid}: ${reason}`);
    this.cid = cid;
    this.reason = reason;
  }
}

function isArchiveIndex(index) {
  return (index.label === 'CountyIndex' || (index.label === 'DataGroupIndex' && index.version === 2)) && Array.isArray(index.shards);
}

/** The two roots of a group, archive first: [{ county: 'FL/lee', key: 'county.cid', kind: 'archive', cid, car? }, { ..., key: 'county.tables', kind: 'tables', cid }]. */
const groupRoots = (county, key, g) => [
  { county, key: `${key}.cid`, kind: 'archive', cid: g.cid, ...(isPackageList(g.cid) ? { schema: g.schema } : {}), ...(g.car ? { car: g.car } : {}) },
  // archiveCar: the group's car file, for a tables CAR that must carry the archive's blocks too (see transferTablesViaS3).
  { county, key: `${key}.tables`, kind: 'tables', cid: g.tables, countyRoot: g.cid, ...(g.car ? { archiveCar: g.car } : {}) },
];

const defaults = () => ({
  fetch: withGatewayToken(),
  rpc: filebaseRpc,
  gateways: gatewayList(),
  deadlineMs: Number(process.env.ATLAS_GATEWAY_DEADLINE_MINUTES ?? 20) * 60_000,
  // One request streams a whole shard subtree; gateways walk it block by block, so a large shard
  // can take longer than 15 minutes on a shared gateway.
  requestMs: Number(process.env.ATLAS_REQUEST_MINUTES ?? 60) * 60_000,
  parallel: Number(process.env.ATLAS_TRANSFER_PARALLEL ?? 32),
  pieceBytes: Number(process.env.ATLAS_PIECE_MB ?? 8) * 1024 * 1024,
  // A pinned import makes Filebase pin the whole DAG before it answers: over 30 minutes for
  // Travis's 11.3M blocks.
  pinMs: Number(process.env.ATLAS_PIN_MINUTES ?? 180) * 60_000,
  pinPollMs: Number(process.env.ATLAS_PIN_POLL_MINUTES ?? 1) * 60_000,
  // When this process must have reported (epoch ms, set by inChild): the pin is watched until then at most.
  deadline: Number(process.env.ATLAS_DEADLINE) || Infinity,
  skipStored: process.env.ATLAS_SKIP_STORED_SHARDS === '1',
  progressDir: process.env.ATLAS_PROGRESS_DIR || undefined,
  // S3 import (see importCarViaS3): the bucket, the multipart part size and parts sent at once, and
  // how long a tables CAR of the parts alone may wait for its pin before the full one is sent.
  bucket: process.env.FILEBASE_BUCKET || 'elephant-atlas',
  s3PartBytes: Number(process.env.ATLAS_S3_PART_MB ?? 64) * 1024 * 1024,
  s3Parallel: Number(process.env.ATLAS_S3_PARALLEL ?? 4),
  tablesCar: process.env.ATLAS_TABLES_CAR || 'full',
  tablesPinMs: Number(process.env.ATLAS_TABLES_PIN_MINUTES ?? 30) * 60_000,
  s3: undefined, // the S3 client; made from the environment when first needed
  sleep,
  now: Date.now,
  log: console.log,
  tmp: undefined,
});

/** GET /ipfs/<path> from the first gateway that answers, retrying the whole list with backoff until the deadline; all failing through the deadline is TransferFailed. */
async function gatewayGet(root, path, accept, d) {
  const started = d.now();
  let last;
  for (let wait = 5_000; ; wait = Math.min(wait * 2, 60_000)) {
    d.signal?.throwIfAborted();
    try {
      const { res, url } = await fetchFromAny(path, { gateways: d.gateways, fetch: d.fetch, headers: { accept }, requestMs: d.requestMs, signal: d.signal });
      d.log(`fetched ${url}`);
      return res;
    } catch (e) {
      d.signal?.throwIfAborted();
      last = e.message;
    }
    d.log(`/ipfs/${path}: ${last}`);
    if (d.now() - started + wait > d.deadlineMs) throw new TransferFailed(root, `/ipfs/${path} not available from any gateway within ${d.deadlineMs / 60_000} min: ${last}`);
    await d.sleep(wait);
  }
}

/**
 * A hashed block decoded as dag-json. A block that hashes to its CID and still does not decode is
 * the publication's own content and will never decode: a TransferFailed, not an error to retry.
 */
function decodeBlock(root, what, bytes) {
  try {
    return decode(bytes);
  } catch (e) {
    throw new TransferFailed(root, `${what} is not dag-json (${e.message})`);
  }
}

/** Whether `bytes` are the block `cid` names. Gateways are not trusted: every block kept from one is checked. */
const hashesTo = async (bytes, cid) => Buffer.compare((await sha256.digest(bytes)).bytes, CID.parse(cid).multihash.bytes) === 0;

async function rawBlock(root, cid, d) {
  const res = await gatewayGet(root, `${cid}?format=raw`, 'application/vnd.ipld.raw', d);
  const bytes = new Uint8Array(await res.arrayBuffer());
  if (!(await hashesTo(bytes, cid))) throw new TransferFailed(root, `${cid}: bytes do not hash to the CID`);
  return bytes;
}

/** A CAR holding one block, as a Blob. */
async function singleBlockCar(cid, bytes) {
  const parsed = CID.parse(cid);
  const { writer, out } = CarWriter.create([parsed]);
  const chunks = [];
  const collected = (async () => {
    for await (const chunk of out) chunks.push(chunk);
  })();
  await writer.put({ cid: parsed, bytes });
  await writer.close();
  await collected;
  return new Blob([Buffer.concat(chunks)], { type: 'application/vnd.ipld.car' });
}

/** Distinct blocks and bytes in a CAR, without keeping the blocks. */
async function carBlocks(bytes, tally) {
  const reader = await CarReader.fromBytes(bytes);
  let count = 0;
  for await (const { cid, bytes: b } of reader.blocks()) {
    count++;
    const key = cid.toString();
    if (!tally.seen.has(key)) {
      tally.seen.add(key);
      tally.bytes += b.length;
    }
  }
  return count;
}

/**
 * dag/import a CAR of `count` blocks and require the node to report exactly that many blocks
 * and, when pinning, the root with no pin error. Filebase answers a pinned import of an
 * incomplete DAG with an empty body and no pin, so a missing Root on the pinned import means
 * the copy is incomplete: TransferFailed. A persistent RPC error is not a TransferFailed.
 */
async function importCar(root, blob, expect, count, pinRoots, d) {
  const form = new FormData();
  form.append('file', blob, 'import.car');
  let lines;
  for (let attempt = 1; ; attempt++) {
    try {
      d.signal?.throwIfAborted();
      lines = await d.rpc(`dag/import?pin-roots=${pinRoots}&stats=true`, { body: form, timeoutMs: pinRoots ? d.pinTimeoutMs ?? d.pinMs : 15 * 60_000, signal: d.signal });
      break;
    } catch (e) {
      d.signal?.throwIfAborted();
      // A pinned import is sent once here: pinRoot decides whether to send it again, since the pin
      // may carry on behind a proxy that dropped the request.
      if (pinRoots) throw e;
      // Filebase drops connections and answers 500 under load; back off and try again.
      if (attempt === 6) throw e;
      d.log(`dag/import attempt ${attempt}: ${e.message}`);
      await d.sleep(15_000 * 2 ** (attempt - 1));
    }
  }
  const rootLine = lines.find((l) => l.Root)?.Root;
  const got = rootLine?.Cid?.['/'];
  if (got !== expect || rootLine.PinErrorMsg) {
    const why = got === undefined ? 'the node returned no root' : got !== expect ? `root ${got}, expected ${expect}` : rootLine.PinErrorMsg;
    if (pinRoots) throw new TransferFailed(root, `pinned import of ${expect} did not pin: ${why}; the copy is incomplete`);
    throw new Error(`dag/import ${expect}: ${why}`);
  }
  const stats = lines.find((l) => l.Stats)?.Stats;
  if (!stats || stats.BlockCount !== count) throw new TransferFailed(root, `dag/import of ${expect} stored ${stats?.BlockCount ?? 'no'} blocks, sent ${count}`);
  return `${stats.BlockCount} blocks, ${stats.BlockBytesCount} bytes`;
}

/** Whether Filebase can serve `cid` at once (not only from this bucket: block/get also finds network blocks). */
async function hasBlock(cid, d) {
  try {
    await d.rpc(`block/get?arg=${cid}`, { timeoutMs: d.presenceMs ?? 30_000 });
    return true;
  } catch (e) {
    return e instanceof SyntaxError; // the block came back but is not JSON lines (rpc parses them)
  }
}

/** Export <path>?format=car to a temp file, count its blocks, import it (pin-roots=false), delete the file. */
async function transferSubtree(root, path, expect, tally, d) {
  const res = await gatewayGet(root, `${path}?format=car`, 'application/vnd.ipld.car', d);
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const file = join(d.tmp, `${expect}.car`);
  try {
    await pipeline(Readable.fromWeb(res.body), createWriteStream(file));
    const count = await carBlocks(readFileSync(file), tally);
    d.log(`imported ${path}: ${await importCar(root, await openAsBlob(file), expect, count, false, d)}`);
  } finally {
    await unlink(file).catch(() => {});
  }
}

/**
 * Whether a failed request may still be running behind Filebase's nginx proxy: the proxy ends any
 * request after 60 minutes with HTTP 504, and under load answers 502 or drops the connection
 * (ECONNRESET, "socket hang up") while the node goes on working.
 */
const isDropped = (e) => /HTTP 50[0234]\b|ECONNRESET|socket hang up|EPIPE|ETIMEDOUT/.test(e?.message ?? '') || ['ECONNRESET', 'EPIPE', 'ETIMEDOUT'].includes(e?.code) || e?.name === 'TimeoutError';

/**
 * Pin `root`, whose DAG is already in the bucket, and prove it pinned. A pinned import makes Filebase
 * pin the whole DAG before it answers, and its proxy gives up on any request after 60 minutes: King
 * County's 8.9M blocks (2026-11-12) were all stored by 17:51, the pinned import answered HTTP 504 at
 * 18:51, and re-sending it ran the root out of time at 19:26; Santa Clara's tables pin (which pins
 * the archive it links to as well) answered 502 after 56 minutes, then ECONNRESET to every re-send.
 * So:
 *   - a root pin/ls already lists (a pin a timed-out run left behind) is not imported again;
 *   - while the pinned import is in flight, pin/ls is asked every ATLAS_PIN_POLL_MINUTES (default 1)
 *     and a listed root is done, whatever the import answers later;
 *   - an import the proxy dropped after a while (504, 502, a reset) is not re-sent: pin/ls is
 *     watched until the pin deadline. One dropped within a few minutes may never have reached the
 *     node, so it is sent again, up to 5 times, 1, 2, 4, 8 and 16 minutes later;
 *   - the pin deadline is ATLAS_PIN_MINUTES (default 180) after the first send, or the process's
 *     own deadline (ATLAS_DEADLINE) when that comes first;
 *   - a pin that never appears is an ordinary error, so the root is deferred, never withdrawn:
 *     a slow pin is Filebase's load, not the publication's fault. The next attempt starts with
 *     pin/ls, so a pin that finishes in between costs it nothing.
 */
async function pinRoot(root, block, d, count = 1) {
  if ((await pinStatus(root, { call: d.rpc })).pinned) {
    d.log(`${root} is already pinned recursively; no pinned import needed`);
    return requirePinned(root, d);
  }
  const started = d.now();
  const until = Math.min(started + d.pinMs, d.deadline);
  const minutes = Math.round((until - started) / 60_000);
  const tick = () => new Promise((r) => setImmediate(r)); // lets an import settle between polls, also with a test's instant sleep
  let resends = 0;
  let inFlight; // { settled, ok, error } of the pinned import being sent, or undefined
  let wait = 0; // when the next send is due (epoch ms), while none is in flight
  const stop = new AbortController();
  const send = () => {
    const sentAt = d.now();
    const call = { sentAt };
    call.promise = importCar(root, block, root, count, true, { ...d, signal: stop.signal, pinTimeoutMs: Math.max(1, until - sentAt) }).then(
      (summary) => Object.assign(call, { settled: true, ok: summary }),
      (error) => Object.assign(call, { settled: true, error }),
    );
    inFlight = call;
  };
  send();
  try {
    for (;;) {
      if (inFlight) await Promise.race([inFlight.promise, d.sleep(d.pinPollMs)]);
      else await d.sleep(d.pinPollMs);
      await tick();
      if (inFlight?.settled) {
        const { ok, error, sentAt } = inFlight;
        inFlight = undefined;
        if (ok) {
          d.log(`imported ${root} (pin-roots=true): ${ok}`);
          break;
        }
        // No root, a pin error, a short count: the DAG is incomplete, the publication's own fault.
        if (error instanceof TransferFailed || !isDropped(error)) throw error;
        const quick = d.now() - sentAt < 5 * 60_000;
        if (quick && resends < 5) {
          wait = d.now() + 60_000 * 2 ** resends++;
          d.log(`pinned import of ${root} dropped after ${Math.round((d.now() - sentAt) / 1000)} s (${error.message.split('\n')[0]}); sending it again in ${Math.round((wait - d.now()) / 60_000)} min, watching pin/ls meanwhile`);
        } else {
          wait = Infinity;
          d.log(`pinned import of ${root} ended at the Filebase proxy (${error.message.split('\n')[0]}); the pin may carry on: watching pin/ls for up to ${minutes} min from the first send`);
        }
      }
      if ((await pinStatus(root, { call: d.rpc })).pinned) {
        d.log(`${root} is listed as pinned recursively${inFlight ? ' while the pinned import was still waiting' : ''}`);
        break;
      }
      // While an import is in flight its own timeout keeps it to the deadline.
      if (!inFlight && d.now() >= until) throw new Error(`${root} was not pinned within ${minutes} min of its pinned import; everything under it is stored, so the next run only waits for the pin again`);
      if (!inFlight && d.now() >= wait) send();
    }
  } finally {
    stop.abort();
  }
  await requirePinned(root, d);
}

async function requirePinned(root, d) {
  const { pinned, why } = await pinStatus(root, { call: d.rpc, tries: 3, sleep: d.sleep });
  if (!pinned) throw new TransferFailed(root, `not pinned recursively after import (${why})`);
}

/**
 * The pieces (shard or part roots) of `root` Filebase confirmed in an earlier attempt, from
 * <d.progressDir>/<root>.json, with `record(cid)` to add one as it is confirmed and `forget()`
 * to drop the file. Without a progress directory nothing is remembered.
 */
function progressOf(root, d) {
  const file = d.progressDir && join(d.progressDir, `${root}.json`);
  let done = new Set();
  try {
    if (file) done = new Set(JSON.parse(readFileSync(file, 'utf8')));
  } catch {
    // no record yet, or an unreadable one: send everything
  }
  return {
    done,
    record(cid) {
      if (!file) return;
      done.add(cid);
      mkdirSync(d.progressDir, { recursive: true });
      writeFileSync(file, JSON.stringify([...done]));
    },
    forget() {
      if (file) rmSync(file, { force: true });
    },
  };
}

/**
 * pinRoot, after `skipped` pieces were not sent because an earlier attempt (or block/get) said
 * the bucket holds them. If the pinned import then finds the DAG incomplete, that is no proof
 * against the publication: the record is dropped and the root deferred, and the next attempt
 * sends every piece.
 */
async function pinAfterSkipping(root, block, skipped, progress, d) {
  try {
    await pinRoot(root, block, d);
  } catch (e) {
    if (!skipped || !(e instanceof TransferFailed)) throw e;
    progress.forget();
    throw new Error(`${e.reason}, after skipping ${skipped} piece(s) taken to be in the bucket already; the next attempt sends every piece`);
  }
  progress.forget();
}

export async function transferArchive(root, deps = {}) {
  const d = { ...defaults(), ...deps };
  const bytes = await rawBlock(root, root, d);
  const index = decodeBlock(root, `root block ${root}`, bytes);
  if (!isArchiveIndex(index)) throw new TransferFailed(root, 'not a DataGroupIndex or CountyIndex block');
  const block = await singleBlockCar(root, bytes);
  const tally = { seen: new Set([root]), bytes: bytes.length };
  d.log(`archive ${root}: ${index.shards.length} shard(s), ${index.count ?? index.properties} records, ${d.parallel} subtree(s) at a time`);
  d.log(`imported ${root} (root block): ${await importCar(root, block, root, 1, false, d)}`);
  // One temp dir for every shard: the jobs get their own copy of the deps (for the pool's signal), so it is made first.
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const progress = progressOf(root, d);
  const todo = index.shards.map((s, i) => ({ path: `${root}/shards/${i}`, cid: s.toString() })).filter((s) => !progress.done.has(s.cid));
  const skipped = index.shards.length - todo.length;
  if (skipped) d.log(`${skipped}/${index.shards.length} shard(s) confirmed by an earlier attempt; sending the rest`);
  await pool(todo.map((s) => async (signal) => (await transferSubtree(root, s.path, s.cid, tally, { ...d, signal }), progress.record(s.cid))), d.parallel);
  await pinAfterSkipping(root, block, skipped, progress, d);
  d.log(`pinned ${root}: ${tally.seen.size} distinct blocks, ${tally.bytes} bytes copied`);
}

const DAG_JSON = 0x0129;
const RAW = 0x55;

/** Every CID a decoded dag-json value links to, in order. */
function linksOf(value, out = []) {
  const cid = CID.asCID(value);
  if (cid) out.push(cid);
  else if (Array.isArray(value)) for (const v of value) linksOf(v, out);
  else if (value && typeof value === 'object' && !(value instanceof Uint8Array)) for (const v of Object.values(value)) linksOf(v, out);
  return out;
}

/** CAR of `blocks` rooted at the last one (in post-order, the subtree's top), as a Blob. */
async function piecesCar(blocks) {
  const { writer, out } = CarWriter.create([blocks.at(-1).cid]);
  const chunks = [];
  const collected = (async () => {
    for await (const chunk of out) chunks.push(chunk);
  })();
  for (const b of blocks) await writer.put(b);
  await writer.close();
  await collected;
  return new Blob([Buffer.concat(chunks)], { type: 'application/vnd.ipld.car' });
}

/**
 * Import the subtree under `top` out of the local CAR, in post-order pieces of at most
 * `d.pieceBytes`. A block already claimed by another subtree (`sent`) is skipped; a block the file
 * lacks is TransferFailed.
 */
async function transferLocalSubtree(root, reader, top, sent, tally, d) {
  // `sent[i]` marks a block Filebase has confirmed (its piece imported). A block only queued in
  // another shard's unconfirmed piece is not sent: Filebase holds an import open while any block in
  // it links to a block the bucket lacks, so two shards skipping each other's queued blocks
  // deadlock. Blocks shared across shards are therefore sent by each shard that needs them before
  // they are confirmed (imports are idempotent). `mine` dedups within this shard's walk.
  const mine = new Uint8Array(reader.size);
  let piece = [];
  let size = 0;
  const flush = async () => {
    if (!piece.length) return;
    const blocks = piece;
    piece = [];
    size = 0;
    await importCar(root, await piecesCar(blocks.map((e) => e.block)), blocks.at(-1).block.cid.toString(), blocks.length, false, d);
    for (const { slot, block } of blocks) {
      if (sent[slot]) continue;
      sent[slot] = 1;
      tally.blocks++;
      tally.bytes += block.bytes.length;
    }
  };
  // Iterative post-order: a block is emitted after every block it links to, and pieces of one
  // shard import in order, so every link of a piece is in it or already confirmed.
  const stack = [{ cid: top, expanded: false }];
  while (stack.length) {
    const entry = stack.pop();
    const key = entry.cid.toString();
    if (!entry.expanded) {
      const i = reader.slotOf(key);
      if (i === undefined) throw new TransferFailed(root, `the car file is missing block ${key}`);
      if (sent[i] || mine[i]) continue;
      mine[i] = 1;
      const block = await reader.get(key);
      entry.block = block;
      entry.slot = i;
      entry.expanded = true;
      stack.push(entry);
      const code = entry.cid.code;
      if (code === DAG_JSON) for (const link of linksOf(decodeBlock(root, `block ${key} of the car file`, block.bytes)).reverse()) stack.push({ cid: link, expanded: false });
      else if (code !== RAW) throw new TransferFailed(root, `block ${key} has codec 0x${code.toString(16)}, which the car transfer does not walk`);
      continue;
    }
    piece.push({ slot: entry.slot, block: entry.block });
    size += entry.block.bytes.length;
    if (size >= d.pieceBytes) await flush();
  }
  await flush();
  d.log?.(`shard ${top} confirmed (${tally.blocks} distinct blocks so far)`);
}

/** Copy an archive from its `car` file: download it once, then import it shard by shard in post-order pieces, then pin the root. */
export async function transferArchiveFromCar(root, car, deps = {}) {
  const d = { ...defaults(), ...deps };
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const file = join(d.tmp, `${root}.car`);
  let reader;
  // The download is inside the try: a run goes on after a failure, and a partial multi-GB file
  // left behind would fill the runner's disk for the counties after it.
  try {
    const res = await gatewayGet(root, car, '*/*', d);
    await pipeline(Readable.fromWeb(res.body), createWriteStream(file));
    // The whole file arrived; if it does not open as a CAR it never will.
    reader = await openCar(file).catch((e) => Promise.reject(new TransferFailed(root, `car file ${car} is not a readable CAR (${e.message})`)));
    const roots = (await reader.getRoots()).map(String);
    if (!roots.includes(root)) throw new TransferFailed(root, `car file ${car} has roots [${roots.join(', ')}]`);
    const rootBlock = await reader.get(CID.parse(root));
    if (!rootBlock) throw new TransferFailed(root, `car file ${car} lacks the root block`);
    if (!(await hashesTo(rootBlock.bytes, root))) throw new TransferFailed(root, `car file ${car}: root block does not hash to the CID`);
    const index = decodeBlock(root, `root block of car file ${car}`, rootBlock.bytes);
    if (!isArchiveIndex(index)) throw new TransferFailed(root, 'not a DataGroupIndex or CountyIndex block');
    const block = await singleBlockCar(root, rootBlock.bytes);
    // One flag per distinct block (a Set of 11M CID strings would double the index's memory).
    const tally = { blocks: 1, bytes: rootBlock.bytes.length };
    const sent = new Uint8Array(reader.size);
    sent[reader.slotOf(root)] = 1;
    d.log(`archive ${root} from car file ${car}: ${index.shards.length} shard(s), ${index.count ?? index.properties} records, ${d.parallel} shard(s) at a time, pieces up to ${d.pieceBytes} bytes`);
    // A shard root Filebase holds means its whole subtree is there: an import that links a block
    // the bucket lacks never returns, so every block was stored only after everything it links to.
    // Checked 4 at a time before any upload (many at once time out; a miss only re-sends the shard).
    const shards = index.shards.map((s) => CID.asCID(s) ?? CID.parse(String(s)));
    // Off unless ATLAS_SKIP_STORED_SHARDS=1: block/get also answers for blocks Filebase finds on the
    // IPFS network, so on an empty bucket it reported all 48 Travis permit shards stored.
    const progress = progressOf(root, d);
    const held = new Set(shards.map(String).filter((s) => progress.done.has(s)));
    if (d.skipStored) await pool(shards.filter((s) => !held.has(s.toString())).map((s) => async () => (await hasBlock(s.toString(), d)) && held.add(s.toString())), 4);
    d.log(`${held.size}/${shards.length} shard(s) already in the bucket; sending the rest`);
    await pool(shards.filter((s) => !held.has(s.toString())).map((s) => async (signal) => (await transferLocalSubtree(root, reader, s, sent, tally, { ...d, signal }), progress.record(s.toString()))), d.parallel);
    await pinAfterSkipping(root, block, held.size, progress, d);
    d.log(`pinned ${root}: ${tally.blocks} distinct blocks, ${tally.bytes} bytes copied`);
  } finally {
    await reader?.close();
    await unlink(file).catch(() => {});
  }
}

/**
 * What a run does with every group on `pages`, given `index` (the committed index.json):
 * `targets` are the roots to transfer, each with its page `path`, `group` key, whether the group
 * is `owed` (the index does not list its cid and tables) and whether it is `inScope`, and `held`
 * the groups it will not transfer because they collide on a root (see holdConflicts in lib.mjs;
 * `claimed` gives the order the groups got their roots in). An owed group transfers the roots
 * the index lacks and rechecks the independent pins of raw tables and of package lists.
 * `all` transfers every root. `only` (ST/name) transfers every root of that
 * county and leaves the others as they are, owed groups included: the run replaces theirs in
 * the queue, so it must publish them, but they are out of scope and a failed transfer never
 * withdraws them. `group` ('counties/FL/lee.json#county') keeps the targets of that one group:
 * a group job of the workflow plans the whole run and transfers its own share.
 */
export function planTransfers(pages, index, { all = false, only, claimed, group } = {}) {
  const published = publishedGroup(index);
  const known = rootsOf((index?.counties ?? []).map((page) => ({ page })));
  const targets = [];
  for (const { path, page } of pages) {
    const county = `${page.state}/${page.county}`;
    const inScope = !only || county === only;
    for (const [key, g] of groupsOf(page)) {
      const owed = isOwed(published(path, key), g);
      const roots = groupRoots(county, key, g).map((t) => ({ ...t, path, group: key, owed, inScope }));
      if (all || (only && inScope)) targets.push(...roots);
      else if (owed) targets.push(...roots.filter((t) => !known.has(t.cid) || (t.kind === 'tables' ? isRawTables(t.cid) : isPackageList(t.cid))));
    }
  }
  const held = holdConflicts(pages, index, [], { claimed });
  return { targets: targets.filter((t) => !heldFor(held, t.path, t.group) && (!group || `${t.path}#${t.group}` === group)), held };
}

/**
 * The workflow's matrix: one entry per group with roots to transfer, in run order, as
 * { group: 'counties/FL/lee.json#county', name: 'FL/lee county', first: <cid of its first root> }
 * (`first` names the group's progress cache).
 */
export function planGroups(pages, index, options) {
  const groups = new Map();
  for (const t of planTransfers(pages, index, options).targets) {
    const id = `${t.path}#${t.group}`;
    if (!groups.has(id)) groups.set(id, { group: id, name: `${t.county} ${t.group}`, first: t.cid });
  }
  return [...groups.values()];
}

/**
 * The holds the group jobs of one run left (`held`, in any order), settled as one run that
 * transferred every group in page order would have: the first `withdrawn` stays withdrawn and
 * the others are deferred (several failing together may be the network), then holdConflicts
 * settles the root collisions on what the transfers did.
 */
export function settleHolds(pages, index, held, options = {}, log = console.log) {
  const order = new Map(pages.flatMap(({ path, page }) => Object.keys(page.groups ?? {}).sort().map((key) => `${path}#${key}`)).map((id, i) => [id, i]));
  const at = (h) => order.get(`${h.path}#${h.key}`) ?? Infinity;
  const settled = held.filter((h) => order.has(`${h.path}#${h.key}`)).sort((a, b) => at(a) - at(b));
  let blamed = false;
  for (const h of settled) {
    if (h.kind !== 'withdrawn') continue;
    if (!blamed) blamed = true;
    else {
      h.kind = 'deferred';
      h.reason += '; not withdrawn: this run already withdrew a publication, and several failing together may be the network';
      log(`deferred ${h.county} ${h.key}: ${h.reason}`);
    }
  }
  const before = settled.map((h) => h.kind);
  holdConflicts(pages, index, settled, options);
  for (const [i, h] of settled.entries()) if (h.kind !== before[i]) log(`${h.kind} ${h.county} ${h.key}: ${h.reason}`);
  return settled;
}

/**
 * What is wrong with the service itself, or undefined when it works, judged on `canaries`, roots
 * the registry already published: for one of them, some gateway must serve the root block
 * (hashed, like every block taken from a gateway) and Filebase must list it as pinned. One is
 * enough: a published root that has itself gone missing is that root's problem, and must not
 * stop every publication, the re-transfer that would repair it included. Three rounds, so a
 * blip is not an outage. Without canaries (an empty registry) there is nothing to judge by and
 * the service is taken to work. It proves the registry's own copy is reachable, not that the
 * network delivers content Filebase does not hold yet; runTransfers allows for that.
 */
export async function outage(canaries, deps = {}) {
  const d = { ...defaults(), ...deps };
  if (!canaries.length) return undefined;
  const served = async (cid) => {
    const problems = [];
    for (const gateway of d.gateways) {
      try {
        const { res, url } = await fetchFromAny(`${cid}?format=raw`, { gateways: [gateway], fetch: d.fetch, headers: { accept: 'application/vnd.ipld.raw' }, requestMs: 60_000 });
        if (await hashesTo(new Uint8Array(await res.arrayBuffer()), cid)) return undefined;
        problems.push(`${url}: bytes do not hash to the CID`);
      } catch (e) {
        problems.push(e.message);
      }
    }
    return `no gateway serves the published root ${cid} (${problems.join('; ')})`;
  };
  let problem;
  for (let round = 1; round <= 3; round++) {
    if (round > 1) await d.sleep(10_000);
    for (const cid of canaries) {
      problem = await served(cid);
      if (problem) continue;
      const { pinned, why } = await pinStatus(cid, { call: d.rpc });
      if (pinned) return undefined;
      problem = why === 'not listed' ? `Filebase does not list the published root ${cid} as pinned` : `Filebase does not answer for the published root ${cid} (${why})`;
    }
  }
  return problem;
}

/**
 * Transfer every target of a plan and return the groups held back, or undefined when the service
 * was already down before the first transfer (nothing was done). `transfer(target, { timeoutMs })`
 * copies one root and `down()` resolves to what is wrong with the service, if anything. A root
 * gets `rootMs` at most and the run `budgetMs`; what does not fit is deferred unattempted.
 * With `options.group` only that group is transferred and the holds are returned unsettled
 * (no collisions resolved): settleHolds does that once every group job of the run is done.
 */
export async function runTransfers(pages, index, options, { transfer, down, log = console.log, error = console.error, now = Date.now, budgetMs = Infinity, rootMs = Infinity }) {
  const started = now();
  // The plan's collision holds only keep the losing groups out of the transfers: who really
  // loses is settled at the end, on what the transfers did. A group that lost a root to one
  // whose transfer then failed is publishable after all, and the next run transfers it.
  const { targets, held: notNow } = planTransfers(pages, index, options);
  const held = [];
  const hold = (t, kind, reason) => held.push(holdOf(pages.find((p) => p.path === t.path), t.group, kind, t.cid, reason));
  for (const h of notNow) log(`not transferred for now: ${h.county} ${h.key}: ${h.reason}`);
  if (!targets.length) log('no roots to transfer');
  else {
    const broken = await down();
    if (broken) {
      error(`nothing transferred: ${broken}`);
      return undefined;
    }
  }
  let blamed = false; // this run has withdrawn a publication for failing to transfer
  for (const [i, t] of targets.entries()) {
    if (heldFor(held, t.path, t.group)) continue; // its archive failed: the tables root has nothing to point at
    const rest = () => targets.slice(i).filter((r) => !heldFor(held, r.path, r.group));
    const left = budgetMs - (now() - started);
    if (left <= 0) {
      for (const r of rest()) if (!heldFor(held, r.path, r.group)) hold(r, 'deferred', 'not attempted: the run was out of time');
      break;
    }
    log(`transferring ${t.county} ${t.key} ${t.cid}${t.car ? ` from car file ${t.car}` : ''}`);
    try {
      await transfer(t, { timeoutMs: Math.min(rootMs, left) });
    } catch (e) {
      const broken = await down();
      // Only a new publication of this run's own scope can be at fault, and only while the service works.
      const atFault = !broken && t.owed && t.inScope && e instanceof TransferFailed;
      const kind = atFault && !blamed ? 'withdrawn' : 'deferred';
      const note = broken ? `; and ${broken}` : atFault && blamed ? '; not withdrawn: this run already withdrew a publication, and several failing together may be the network' : '';
      if (kind === 'withdrawn') blamed = true;
      if (!(e instanceof TransferFailed)) error(e.stack ?? e.message);
      error(`FAIL ${t.county} ${t.key} (${kind}): ${e.message}${note}`);
      hold(t, kind, `${t.owed ? '' : 'already published, but it would not transfer again: '}${e.reason ?? e.message}${note}`);
      if (broken) {
        for (const r of rest()) if (!heldFor(held, r.path, r.group)) hold(r, 'deferred', `not attempted: ${broken}`);
        break;
      }
    }
  }
  if (options.group) return held;
  const before = held.map((h) => h.kind);
  holdConflicts(pages, index, held, options);
  for (const [i, h] of held.entries()) if (h.kind !== before[i]) log(`${h.kind} ${h.county} ${h.key}: ${h.reason}`);
  return held;
}

// A raw block has no IPFS links. Even when Filebase already pins the manifest, read and
// hash it to find the independent pins the transfer and the index must both check.
export async function rawTables(root, countyRoot, deps = {}) {
  const bytes = await rawBlock(root, root, { ...defaults(), ...deps });
  const node = decodeBlock(root, 'tables block', bytes);
  try {
    return { bytes, parts: tableParts(node, root, countyRoot).map((part) => part.cid) };
  } catch (e) {
    throw new TransferFailed(root, e.message);
  }
}

/** The packages of a raw package list, read and hashed like a raw tables block. */
export async function rawPackages(root, schema, deps = {}) {
  const bytes = await rawBlock(root, root, { ...defaults(), ...deps });
  const node = decodeBlock(root, 'package list', bytes);
  try {
    return { bytes, packages: packagesOf(node, schema) };
  } catch (e) {
    throw new TransferFailed(root, e.message);
  }
}

// Check the complete UnixFS file before importing it. An export can end cleanly but
// lack a chunk, so try the next gateway with a fresh CAR even in that case.
async function writePartCar(root, cid, file, d) {
  const gateways = [...d.gateways];
  for (let attempt = 1; ; attempt++) {
    const res = await gatewayGet(root, `${cid}?format=car`, 'application/vnd.ipld.car', { ...d, gateways });
    const writer = createCarFile(file, cid);
    try {
      const seen = new Set();
      const links = [CID.parse(cid)];
      // A gateway may drop the stream before the header. Only a hash mismatch
      // implicates the publication, so let read errors defer it after retries.
      for await (const { cid: block, bytes } of await CarBlockIterator.fromIterable(res.body)) {
        if (!(await blockHashes(block, bytes))) throw new TransferFailed(root, `part ${cid}: block ${block} does not hash to its CID`);
        const key = cidKey(block);
        if (seen.has(key)) continue;
        seen.add(key);
        if (block.code === dagPb.code) for (const link of dagPb.decode(bytes).Links) links.push(link.Hash);
        writer.put(block, bytes);
      }
      for (const link of links) if (!seen.has(cidKey(link))) throw new Error(`part ${cid} is missing block ${link}`);
      return writer.blocks;
    } catch (e) {
      if (attempt >= DOWNLOAD_ATTEMPTS) throw e;
      d.log(`part ${cid}: ${e.message}; retrying`);
      gateways.push(gateways.shift());
    } finally {
      writer.close();
    }
    await d.sleep(dropBackoffMs(attempt));
  }
}

async function transferRawTables(t, via, d) {
  const { bytes, parts } = await rawTables(t.cid, t.countyRoot, d);
  // Transfer one part at a time. Only recursive pins count as progress between attempts.
  for (const cid of [...parts, t.cid]) {
    if ((await pinStatus(cid, { call: d.rpc })).pinned) continue;
    d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
    const file = join(d.tmp, `${cid}.car`);
    try {
      let count = 1;
      if (cid === t.cid) await writeFile(file, (await singleBlockCar(cid, bytes)).stream());
      else count = await writePartCar(t.cid, cid, file, d);
      if (via === 'rpc') await pinRoot(cid, await openAsBlob(file), d, count);
      else await importCarViaS3(cid, file, carKey({ ...t, cid }, cid === t.cid ? '-tables' : '-part'), d);
    } finally {
      await unlink(file).catch(() => {});
    }
  }
}

/** Copy every package that is not pinned yet, each as an archive of its own, then the list. */
async function transferPackages(t, via, deps) {
  const d = { ...defaults(), ...deps };
  const { bytes, packages } = await rawPackages(t.cid, t.schema, d);
  for (const { name, cid } of packages) {
    d.log(`package ${name} of ${t.cid}`);
    await transferOne({ county: t.county, group: t.group, key: t.key, kind: 'archive', cid }, { ...deps, via });
  }
  if ((await pinStatus(t.cid, { call: d.rpc })).pinned) return;
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const file = join(d.tmp, `${t.cid}.car`);
  try {
    await writeFile(file, (await singleBlockCar(t.cid, bytes)).stream());
    if (via === 'rpc') await pinRoot(t.cid, await openAsBlob(file), d);
    else await importCarViaS3(t.cid, file, carKey(t, '-packages'), d);
  } finally {
    await unlink(file).catch(() => {});
  }
}

/** Copy one target. Only a recursive DAG pin covers all the target's dependencies. */
export async function transferOne(t, { via = process.env.ATLAS_PIN_VIA || 's3', ...deps } = {}) {
  if (via !== 'rpc' && via !== 's3') throw new Error(`ATLAS_PIN_VIA must be s3 or rpc, not ${JSON.stringify(via)}`);
  if (t.kind === 'tables' && isRawTables(t.cid)) return transferRawTables(t, via, { ...defaults(), ...deps });
  if (t.kind === 'archive' && isPackageList(t.cid)) return transferPackages(t, via, deps);
  const pin = await pinStatus(t.cid, { call: deps.rpc });
  if (pin.pinned) return console.log(`already pinned ${t.cid}${pin.bucket ? ` in ${pin.bucket}` : ''}; skipped`);
  if (via === 'rpc') {
    if (t.kind === 'tables') return transferTables(t.cid, deps);
    return t.car ? transferArchiveFromCar(t.cid, t.car, deps) : transferArchive(t.cid, deps);
  }
  return t.kind === 'tables' ? transferTablesViaS3(t, deps) : transferArchiveViaS3(t, deps);
}

/**
 * Copy one target in a process of its own, with `timeoutMs` at most. Indexing a county-sized CAR
 * can exhaust the heap, and a process that dies or hangs must cost that root only: here it is
 * an ordinary Error (deferred), and the run goes on. The child (`argv`, this script by default,
 * given `--one <target> --result <file>`) writes { ok } or { failed: reason } (a TransferFailed)
 * or { error } to the file; its temp files live in a directory removed here whatever happens.
 */
export async function inChild(t, timeoutMs, argv = [fileURLToPath(import.meta.url)]) {
  const dir = await mkdtemp(join(tmpdir(), 'atlas-root-'));
  const result = join(dir, 'result.json');
  try {
    // The child stops waiting for a pin a little before it would be killed, so it can say so.
    const deadline = Number.isFinite(timeoutMs) ? { ATLAS_DEADLINE: String(Date.now() + timeoutMs - Math.min(5 * 60_000, timeoutMs / 10)) } : {};
    const child = spawn(process.execPath, [...argv, '--one', JSON.stringify(t), '--result', result], { stdio: 'inherit', env: { ...process.env, TMPDIR: dir, ...deadline }, ...(Number.isFinite(timeoutMs) ? { timeout: timeoutMs } : {}) });
    const [code, signal] = await new Promise((resolve, reject) => {
      child.on('error', reject);
      child.on('exit', (...ended) => resolve(ended));
    });
    let said = {};
    try {
      said = JSON.parse(readFileSync(result, 'utf8'));
    } catch {
      // no result: the process did not get that far
    }
    if (code === 0 && said.ok) return;
    if (said.failed) throw new TransferFailed(t.cid, said.failed);
    throw new Error(said.error ?? `the transfer process ended on ${signal ?? `exit code ${code}`} without a result (out of memory, or out of time)`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

export async function transferTables(root, deps = {}) {
  const d = { ...defaults(), ...deps };
  const bytes = await rawBlock(root, root, d);
  const tables = decodeBlock(root, `tables block ${root}`, bytes);
  if (tables.label !== 'CountyTables' || !tables.tables) throw new TransferFailed(root, 'not a CountyTables block');
  const block = await singleBlockCar(root, bytes);
  const tally = { seen: new Set([root]), bytes: bytes.length };
  const names = Object.keys(tables.tables).sort();
  d.log(`tables ${root}: ${names.length} table(s), ${names.reduce((n, t) => n + tables.tables[t].parts.length, 0)} part(s)`);
  // The tables block goes in last: Filebase holds a dag/import open while any block it carries
  // links to something the bucket lacks, so importing it before its parts never returns.
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const progress = progressOf(root, d);
  const parts = names.flatMap((name) => tables.tables[name].parts.map((part, i) => ({ path: `${root}/tables/${name}/parts/${i}/cid`, cid: part.cid.toString() })));
  const todo = parts.filter((p) => !progress.done.has(p.cid));
  if (todo.length < parts.length) d.log(`${parts.length - todo.length}/${parts.length} part(s) confirmed by an earlier attempt; sending the rest`);
  await pool(todo.map((p) => async (signal) => (await transferSubtree(root, p.path, p.cid, tally, { ...d, signal }), progress.record(p.cid))), d.parallel);
  await pinAfterSkipping(root, block, parts.length - todo.length, progress, d);
  d.log(`pinned ${root}: ${tally.seen.size} distinct blocks, ${tally.bytes} bytes copied (the county_root link is pinned by the archive transfer)`);
}

// ---- S3 import (ATLAS_PIN_VIA=s3, the default)
//
// A root goes into the bucket as one CAR file of its DAG, uploaded through Filebase's S3 endpoint
// (s3.filebase.com, SigV4, the same FILEBASE_ACCESS_KEY / FILEBASE_SECRET_KEY as the RPC) with the
// object metadata import=car: Filebase imports the CAR and pins its root. Evidence, 2026-11-13:
// Chester County's 1.8 GB county.car took 18.5 min to upload with `aws s3 cp --metadata import=car`
// and its root was pinned 3 s after the upload ended; a server-side copy of King County's CAR into
// this bucket under import/ with import=car pinned its root within 2 s, and the 10 counties the RPC
// path had left unpinned were unstuck that way. Roots sent by dag/import, then a pinned import of
// the root block, had no pin record at all, and the pinned import itself ended in HTTP 504/502 at
// the proxy.
//   - archive with `car`: the car file is downloaded once and uploaded as it is;
//   - archive without: the root block and each shard's CAR export are written into one CAR file,
//     every block hashed against its CID and written once;
//   either way the file must hold the root's whole DAG before it is uploaded (every block linked
//   from the root is in it and hashes to its CID), or the publication is at fault (TransferFailed);
//   - raw tables: a CAR per distinct Parquet CID, then the single manifest block in its own CAR;
//   - DAG-JSON tables: the tables block, each Parquet part's CAR export and the archive's blocks (from the
//     group's car file, or shard by shard from the gateways), in one CAR rooted at the tables block,
//     so the tables CAR is a complete DAG on its own. The tables block links to the archive
//     (county_root), and Filebase pins a root only from a CAR that holds every block reachable from
//     it: its import does not combine the upload with the archive already pinned in this bucket
//     (Filebase support, 2026-11-13). ATLAS_TABLES_CAR=parts first sends the tables block and its
//     parts alone, waits ATLAS_TABLES_PIN_MINUTES (default 30), then sends the complete one.
// Objects are keyed import/<ST>-<county>-<group>[-tables[-full]|-part]-<root>.car: deterministic, so a
// re-run finds the object it uploaded, and never the key of another version of the same group
// (overwriting that object could unpin a root the index still lists). The request that ends an
// upload can take as long as Filebase takes to read the CAR (a 1.6 KB tables CAR took over a
// minute), so it waits until the pin deadline while pin/ls is asked every ATLAS_PIN_POLL_MINUTES.
// A pin that does not appear is an ordinary error: the root is deferred, never withdrawn.

/** The S3 key a target's CAR is uploaded under. */
export const carKey = (t, suffix = '') => `import/${t.county.replace('/', '-')}-${t.group}${suffix}-${t.cid}.car`;

/** Whether `bytes` are the block `cid` names (sha2-256, or an identity CID that carries its bytes). */
async function blockHashes(cid, bytes) {
  const { code, digest } = cid.multihash;
  if (code === 0x00) return Buffer.compare(Buffer.from(digest), Buffer.from(bytes)) === 0;
  if (code !== sha256.code) return false;
  return Buffer.compare(Buffer.from((await sha256.digest(bytes)).digest), Buffer.from(digest)) === 0;
}

const cidKey = (cid) => Buffer.from(cid.bytes).toString('latin1');

/**
 * A set of CID keys that can hold more than V8's limit of 2^24 entries per Set (AZ/maricopa's
 * 31.5M-block archive, 2026-11-25: "RangeError: Set maximum size exceeded" in appendCar). The
 * same has/add/size and iteration as a Set, split over Sets of at most `chunk` keys.
 */
export class KeySet {
  constructor(items = [], chunk = 8_000_000) {
    this.chunk = chunk;
    this.sets = [new Set()];
    for (const k of items) this.add(k);
  }
  has(k) {
    for (const s of this.sets) if (s.has(k)) return true;
    return false;
  }
  add(k) {
    if (this.has(k)) return this;
    let s = this.sets[this.sets.length - 1];
    if (s.size >= this.chunk) this.sets.push((s = new Set()));
    s.add(k);
    return this;
  }
  get size() {
    return this.sets.reduce((n, s) => n + s.size, 0);
  }
  *[Symbol.iterator]() {
    for (const s of this.sets) yield* s;
  }
}

/**
 * Copy the blocks of the CAR `source` (an async iterable of bytes) into `writer`, each hashed
 * against its CID (a block that does not is TransferFailed: the gateway, or the publication, sent
 * bad bytes) and written once (`seen`, CID keys). Returns the set of `want` CIDs it carried.
 */
async function appendCar(root, what, source, writer, seen, want = []) {
  const wanted = new Set(want.map(String));
  const found = new Set();
  let reader;
  try {
    reader = await CarBlockIterator.fromIterable(source);
  } catch (e) {
    throw new TransferFailed(root, `${what} is not a readable CAR (${e.message})`);
  }
  for await (const { cid, bytes } of reader) {
    if (!(await blockHashes(cid, bytes))) throw new TransferFailed(root, `${what}: block ${cid} does not hash to its CID`);
    const s = cid.toString();
    if (wanted.has(s)) found.add(s);
    const key = cidKey(cid);
    if (seen.has(key)) continue;
    seen.add(key);
    writer.put(cid, bytes);
  }
  return found;
}

/** Throw unless `file` is a complete CAR (every block decodes to its end) holding `cid`. */
async function readWholeCar(file, cid) {
  const it = await CarBlockIterator.fromIterable(createReadStream(file));
  let found = false;
  for await (const b of it) if (b.cid.toString() === cid) found = true;
  if (!found) throw new Error(`the download lacks the block ${cid}`);
}

/** The blocks of the CAR `source` (bytes) that hash to their CIDs, up to where it stops decoding, added to `blocks` by CID string. */
async function carPrefix(source, blocks = new Map()) {
  try {
    for await (const { cid, bytes } of await CarBlockIterator.fromIterable(source)) if (await blockHashes(cid, bytes)) blocks.set(cid.toString(), { cid, bytes });
  } catch {
    // What is missing is fetched by fillSubtree.
  }
  return blocks;
}

/**
 * The subtree under `top` as [{ cid, bytes }]: the blocks `blocks` holds, and for every other block
 * it reaches the export of that block's own subtree (?format=car, as much of it as decodes), or the
 * block alone (?format=raw) when that export lacks it, `d.parallel` at a time; every block hashed.
 * A block another export already wrote (`seen`) is not walked again. Filebase's gateway caches a CAR
 * export that failed midway, with "[Gateway Error: CAR stream truncated, response is incomplete]"
 * as the last bytes of a 200 (cache-control immutable), and serves it on every request after that
 * (GA/fulton, NC/wake, 2026-11-27); the exports of the subtrees under it are separate cache entries.
 * Subtree exports, not single blocks: Filebase answers HTTP 429 at a few requests a second.
 */
async function fillSubtree(root, top, blocks, seen, d) {
  const out = [];
  const visited = new Set([top]);
  let frontier = [CID.parse(top)];
  let fetched = 0;
  while (frontier.length) {
    const need = frontier.filter((c) => !blocks.has(c.toString()));
    await pool(
      need.map((cid) => async (signal) => {
        const k = cid.toString();
        if (blocks.has(k)) return; // an export of a sibling's subtree carried it
        const res = await gatewayGet(root, `${k}?format=car`, 'application/vnd.ipld.car', { ...d, signal });
        const before = blocks.size;
        await carPrefix(Readable.fromWeb(res.body), blocks);
        fetched += blocks.size - before;
        if (!blocks.has(k)) (blocks.set(k, { cid, bytes: await rawBlock(root, k, { ...d, signal }) }), fetched++);
      }),
      d.parallel,
    );
    const next = [];
    for (const cid of frontier) {
      const b = blocks.get(cid.toString());
      out.push(b);
      if (cid.code === RAW) continue;
      if (cid.code !== DAG_JSON) throw new Error(`block ${cid} has codec 0x${cid.code.toString(16)}, which the block-by-block fetch does not walk`);
      for (const l of linksOf(decodeBlock(root, `block ${cid}`, b.bytes))) {
        const s = l.toString();
        if (visited.has(s) || seen.has(cidKey(l))) continue;
        visited.add(s);
        next.push(l);
      }
    }
    frontier = next;
  }
  d.log(`/ipfs/${top}: ${out.length} block(s), ${fetched} of them from the exports of the subtrees it lacked`);
  return out;
}

/**
 * Export each `item` ({ path, cid }) as CAR from the gateways, `d.parallel` at a time, each to a
 * temp file first (a slow gateway must not hold the others' writes), then append it to `writer`;
 * an export that lacks its own root block is TransferFailed. An export no attempt read whole is
 * completed from the exports of the subtrees it lacks (see fillSubtree).
 */
async function appendExports(root, items, writer, seen, d, label) {
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  let appending = Promise.resolve();
  let done = 0;
  await pool(
    items.map((item) => async (signal) => {
      const file = join(d.tmp, `${item.cid}.export.car`);
      try {
        // A gateway can drop the connection partway through the body ("terminated", ECONNRESET);
        // gatewayGet only retries getting a response, so the whole download is retried here.
        // One gateway can also send the same unreadable body for a path every time while another
        // serves it whole, so each retry starts from the next gateway in the list. Filebase caches an
        // export that failed midway as immutable and serves it on every request for that URL (see
        // fillSubtree), so the retries alternate with the export of the same DAG by its own CID, a
        // URL of its own in that cache.
        const gateways = [...d.gateways];
        let filled;
        for (let attempt = 1; ; attempt++) {
          const path = attempt % 2 ? item.path : item.cid;
          const res = await gatewayGet(root, `${path}?format=car`, 'application/vnd.ipld.car', { ...d, gateways, signal });
          try {
            await pipeline(Readable.fromWeb(res.body), createWriteStream(file));
            // A gateway can also end the body early without an error; the CAR then stops mid-block.
            // Read it through before accepting it, so a cut-off download is retried, not appended.
            await readWholeCar(file, item.cid);
            break;
          } catch (e) {
            signal?.throwIfAborted();
            if (attempt >= DOWNLOAD_ATTEMPTS) {
              d.log(`/ipfs/${path}: no download read whole (${e.message}); fetching the subtrees it lacks`);
              filled = await fillSubtree(root, item.cid, await carPrefix(createReadStream(file)), seen, { ...d, signal });
              break;
            }
            d.log(`/ipfs/${path}: download dropped (${e.message}); retry ${attempt}/${DOWNLOAD_ATTEMPTS - 1}`);
            gateways.push(gateways.shift());
            await d.sleep(dropBackoffMs(attempt));
          }
        }
        const append = appending.then(async () => {
          if (filled) {
            for (const { cid, bytes } of filled) if (!seen.has(cidKey(cid))) (seen.add(cidKey(cid)), writer.put(cid, bytes));
            return;
          }
          const found = await appendCar(root, `/ipfs/${item.path}`, createReadStream(file), writer, seen, [item.cid]);
          if (!found.has(item.cid)) throw new TransferFailed(root, `/ipfs/${item.path}?format=car lacks the block ${item.cid}`);
        });
        appending = append.catch(() => {});
        await append;
        done++;
        if (done === items.length || done % Math.max(1, Math.round(items.length / 10)) === 0) d.log(`${label}: ${done}/${items.length} written (${writer.blocks} blocks)`);
      } finally {
        await unlink(file).catch(() => {});
      }
    }),
    d.parallel,
  );
}

/** Write archive `root` from the gateways into `writer`: its root block, then each shard's CAR export. Returns the archive index. */
async function appendArchiveFromGateways(root, writer, seen, d) {
  const bytes = await rawBlock(root, root, d);
  const index = decodeBlock(root, `root block ${root}`, bytes);
  if (!isArchiveIndex(index)) throw new TransferFailed(root, 'not a DataGroupIndex or CountyIndex block');
  const cid = CID.parse(root);
  if (!seen.has(cidKey(cid))) (seen.add(cidKey(cid)), writer.put(cid, bytes));
  d.log(`archive ${root}: ${index.shards.length} shard(s), ${index.count ?? index.properties} records, exporting ${d.parallel} at a time`);
  await appendExports(root, index.shards.map((s, i) => ({ path: `${root}/shards/${i}`, cid: s.toString() })), writer, seen, d, `archive ${root} shards`);
  return index;
}

/**
 * Prove the CAR `file` holds archive `root`'s whole DAG: `root` is one of its roots (unless
 * `asRoot` is false: a full tables CAR is rooted at the tables block) and is an archive index, and
 * every block reachable from it is in the file and hashes to its CID. Anything else is the
 * publication's (or the gateways') fault: TransferFailed. Returns the number of blocks reached.
 */
async function checkArchiveCar(root, file, what, { asRoot = true } = {}) {
  const reader = await openCar(file).catch((e) => Promise.reject(new TransferFailed(root, `${what} is not a readable CAR (${e.message})`)));
  try {
    const roots = (await reader.getRoots()).map(String);
    if (asRoot && !roots.includes(root)) throw new TransferFailed(root, `${what} has roots [${roots.join(', ')}]`);
    const seen = new Uint8Array(reader.size);
    const stack = [CID.parse(root)];
    let reached = 0;
    while (stack.length) {
      const cid = stack.pop();
      const key = cid.toString();
      const slot = reader.slotOf(key);
      if (slot === undefined) throw new TransferFailed(root, `${what} is missing block ${key}`);
      if (seen[slot]) continue;
      seen[slot] = 1;
      reached++;
      const { bytes } = await reader.get(key);
      if (!(await blockHashes(cid, bytes))) throw new TransferFailed(root, `${what}: block ${key} does not hash to its CID`);
      if (key === root) {
        const index = decodeBlock(root, `root block of ${what}`, bytes);
        if (!isArchiveIndex(index)) throw new TransferFailed(root, 'not a DataGroupIndex or CountyIndex block');
      }
      if (cid.code === DAG_JSON) stack.push(...linksOf(decodeBlock(root, `block ${key} of ${what}`, bytes)));
      else if (cid.code !== RAW) throw new TransferFailed(root, `block ${key} has codec 0x${cid.code.toString(16)}, which the archive check does not walk`);
    }
    return reached;
  } finally {
    await reader.close();
  }
}

/**
 * Upload the CAR `file` (rooted at `root`) to `key` with import=car and wait until pin/ls lists
 * `root`, for `pinMs` at most (and never past the process's deadline):
 *   - an object already at `key` that Filebase imported as this root (metadata cid) and has not
 *     failed to pin is not uploaded again; pin/ls is watched;
 *   - while the upload is in flight pin/ls is asked every ATLAS_PIN_POLL_MINUTES, and a listed root
 *     is done whatever the upload answers later;
 *   - an upload whose ending request (PUT, CompleteMultipartUpload) the proxy dropped (502, 504, a
 *     reset, a timeout) is not sent again when the object is there: pin/ls is watched. Any other
 *     failed upload is sent again, up to 3 times in all; 4xx other than 429 is final. An error
 *     document in a 200 answer (Filebase's "ServiceUnavailable: Upload temporarily unavailable.
 *     Please retry." at CompleteMultipartUpload, 2026-11-25) is the server's failure, like a 5xx,
 *     and is sent again;
 *   - an object Filebase marks Pinning-Status failed ends the wait at once.
 * Every failure here is an ordinary Error (deferred, never withdrawn).
 */
async function importCarViaS3(root, file, key, d, pinMs = d.pinMs) {
  const s3 = (d.s3 ??= filebaseS3(process.env, { log: d.log, sleep: d.sleep }));
  const size = statSync(file).size;
  const started = d.now();
  const until = Math.min(started + pinMs, d.deadline);
  const minutes = Math.max(0, Math.round((until - started) / 60_000));
  const tick = () => new Promise((r) => setImmediate(r));
  const head = () => s3.headObject(d.bucket, key).catch((e) => (d.log(`HEAD ${key}: ${e.message}`), undefined));
  const imported = (h) => h && h.size === size && [h.metadata.cid, h.metadata['atlas-root']].includes(root);
  const stop = new AbortController();
  let upload; // { settled, ok, error } of the upload in flight
  let attempts = 0;
  const start = () => {
    attempts++;
    const u = {};
    u.promise = s3
      .uploadFile(d.bucket, key, file, { metadata: { import: 'car', 'atlas-root': root }, partBytes: d.s3PartBytes, parallel: d.s3Parallel, completeTimeoutMs: Math.max(1, until - d.now()), signal: stop.signal })
      .then((ok) => Object.assign(u, { settled: true, ok }), (error) => Object.assign(u, { settled: true, error }));
    upload = u;
  };
  const before = await head();
  if (imported(before) && before.metadata.cid === root && before.metadata['pinning-status'] !== 'failed') d.log(`${key} already holds ${root} (pinning status ${before.metadata['pinning-status'] ?? 'unknown'}); not uploading it again`);
  else {
    d.log(`uploading ${key} (${size} bytes) with import=car`);
    start();
  }
  try {
    for (;;) {
      if (upload) await Promise.race([upload.promise, d.sleep(d.pinPollMs)]);
      else await d.sleep(d.pinPollMs);
      await tick();
      if (upload?.settled) {
        const { ok, error } = upload;
        upload = undefined;
        if (ok) d.log(`uploaded ${key}: ${ok.parts} part(s), ${ok.size} bytes; watching pin/ls for ${root}`);
        else if (error.name === 'AbortError') throw error;
        else if (error.phase === 'complete' && isDropped(error) && imported(await head())) d.log(`upload of ${key} ended at the proxy (${error.message.split('\n')[0]}) with the object stored; watching pin/ls for up to ${minutes} min`);
        else if (attempts < 3 && !(error instanceof S3Error && error.status < 500 && error.status !== 429 && error.status !== 200) && d.now() < until) {
          d.log(`upload of ${key} failed (${error.message.split('\n')[0]}); sending it again`);
          start();
          continue;
        } else throw new Error(`S3 import of ${root} as ${key} failed: ${error.message}`);
      }
      if ((await pinStatus(root, { call: d.rpc })).pinned) {
        d.log(`${root} is listed as pinned recursively${upload ? ' while its upload was still waiting' : ''}`);
        break;
      }
      if (!upload) {
        const h = await head();
        if (h?.metadata['pinning-status'] === 'failed') throw new Error(`Filebase could not pin ${root} from ${key} (Pinning-Status: failed)`);
        if (d.now() >= until) throw new Error(`${root} was not pinned within ${minutes} min of uploading ${key} with import=car (Pinning-Status: ${h?.metadata['pinning-status'] ?? 'no object'}); the next run watches it again`);
      }
    }
  } finally {
    stop.abort();
  }
  await requirePinned(root, d);
}

/** Copy archive target `t` as one import=car object: from its car file, or built from the gateways. */
export async function transferArchiveViaS3(t, deps = {}) {
  const d = { ...defaults(), ...deps };
  const root = t.cid;
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const file = join(d.tmp, `${root}.car`);
  // Inside the try: a partial multi-GB file left behind would fill the runner's disk.
  try {
    let what;
    if (t.car) {
      what = `car file ${t.car}`;
      const res = await gatewayGet(root, t.car, '*/*', d);
      await pipeline(Readable.fromWeb(res.body), createWriteStream(file));
    } else {
      what = `the CAR built from the gateways`;
      const writer = createCarFile(file, root);
      try {
        await appendArchiveFromGateways(root, writer, new KeySet(), d);
      } finally {
        writer.close();
      }
    }
    const blocks = await checkArchiveCar(root, file, what);
    d.log(`archive ${root}: ${what} holds the whole DAG (${blocks} blocks, ${statSync(file).size} bytes)`);
    await importCarViaS3(root, file, carKey(t), d);
    d.log(`pinned ${root} from ${carKey(t)}`);
  } finally {
    await unlink(file).catch(() => {});
  }
}

/** Copy tables target `t` as an import=car object carrying its tables block, parts and the archive's blocks (tablesCar 'parts': the block and parts alone first). */
export async function transferTablesViaS3(t, deps = {}) {
  const d = { ...defaults(), ...deps };
  const root = t.cid;
  const bytes = await rawBlock(root, root, d);
  const tables = decodeBlock(root, `tables block ${root}`, bytes);
  if (tables.label !== 'CountyTables' || !tables.tables) throw new TransferFailed(root, 'not a CountyTables block');
  const countyRoot = CID.asCID(tables.county_root)?.toString();
  const names = Object.keys(tables.tables).sort();
  const parts = names.flatMap((name) => tables.tables[name].parts.map((part, i) => ({ path: `${root}/tables/${name}/parts/${i}/cid`, cid: part.cid.toString() })));
  d.log(`tables ${root}: ${names.length} table(s), ${parts.length} part(s), county_root ${countyRoot}`);
  d.tmp ??= await mkdtemp(join(tmpdir(), 'atlas-transfer-'));
  const file = join(d.tmp, `${root}.car`);
  const full = join(d.tmp, `${root}.full.car`);
  try {
    const seen = new KeySet([cidKey(CID.parse(root))]);
    const writer = createCarFile(file, root);
    try {
      writer.put(CID.parse(root), bytes);
      await appendExports(root, parts, writer, seen, d, `tables ${root} parts`);
    } finally {
      writer.close();
    }
    if (d.tablesCar !== 'full') {
      try {
        await importCarViaS3(root, file, carKey(t, '-tables'), d, Math.min(d.tablesPinMs, d.pinMs));
        return d.log(`pinned ${root} from ${carKey(t, '-tables')} (its county_root ${countyRoot} was already pinned in the bucket)`);
      } catch (e) {
        // Only a cancelled run stops here; an AbortError from the pin window's own timeout (the
        // CompleteMultipartUpload that waited until tablesPinMs) means "did not pin", so fall back.
        if (e instanceof TransferFailed || d.signal?.aborted) throw e;
        d.log(`tables ${root} did not pin from its parts alone (${e.message.split('\n')[0]}); sending it again with the archive's blocks`);
      }
    }
    if (!countyRoot) throw new TransferFailed(root, 'the tables block has no county_root link to send the archive by');
    const writer2 = createCarFile(full, root);
    try {
      await appendCar(root, 'the tables CAR', createReadStream(file), writer2, new KeySet());
      const seen2 = new KeySet(seen);
      if (t.archiveCar) {
        const res = await gatewayGet(root, t.archiveCar, '*/*', d);
        await appendCar(root, `car file ${t.archiveCar}`, Readable.fromWeb(res.body), writer2, seen2);
      } else await appendArchiveFromGateways(countyRoot, writer2, seen2, d);
    } finally {
      writer2.close();
    }
    await unlink(file).catch(() => {});
    await checkArchiveCar(countyRoot, full, `the full tables CAR of ${root}`, { asRoot: false });
    await importCarViaS3(root, full, carKey(t, '-tables-full'), d);
    d.log(`pinned ${root} from ${carKey(t, '-tables-full')}`);
  } finally {
    await unlink(file).catch(() => {});
    await unlink(full).catch(() => {});
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const arg = (name) => (process.argv.includes(name) ? process.argv[process.argv.indexOf(name) + 1] : undefined);
  // --one <target json> --result <file>: one root, as the child process of inChild.
  if (arg('--one')) {
    try {
      await transferOne(JSON.parse(arg('--one')));
      writeFileSync(arg('--result'), JSON.stringify({ ok: true }));
      process.exit(0);
    } catch (e) {
      console.error(e.stack ?? e.message);
      writeFileSync(arg('--result'), JSON.stringify(e instanceof TransferFailed ? { failed: e.reason } : { error: e.message }));
      process.exit(1);
    }
  }
  const root = process.cwd();
  const all = process.argv.includes('--all');
  // --county ST/name: every root of that county on HEAD again (re-runs one publication after a fix).
  const only = arg('--county');
  const group = arg('--group');
  const index = JSON.parse(indexAt('HEAD', root) ?? 'null');
  const pages = pagesAt('HEAD', root);
  const options = { all, only, claimed: claimOrder(root), group };
  const output = (line) => process.env.GITHUB_OUTPUT && appendFileSync(process.env.GITHUB_OUTPUT, `${line}\n`);
  const writeHeld = (held) => {
    if (process.env.ATLAS_HELD) writeFileSync(process.env.ATLAS_HELD, JSON.stringify(held, null, 2));
    output(`withdrawn=${held.filter((h) => h.kind === 'withdrawn').length}`);
  };
  if (process.argv.includes('--plan')) {
    const matrix = planGroups(pages, index, options);
    for (const g of matrix) console.log(`to transfer: ${g.name}`);
    if (!matrix.length) console.log('no roots to transfer');
    output(`matrix=${JSON.stringify(matrix)}`);
    output(`count=${matrix.length}`);
    process.exit(0);
  }
  if (arg('--settle')) {
    const dir = arg('--settle');
    let files = [];
    try {
      files = readdirSync(dir).filter((f) => f.endsWith('.json'));
    } catch {
      // no group job left a hold
    }
    const held = settleHolds(pages, index, files.flatMap((f) => JSON.parse(readFileSync(join(dir, f), 'utf8'))), options);
    for (const h of held) console.log(`${h.kind} ${h.county} ${h.key}: ${h.reason}`);
    writeHeld(held);
    process.exit(0);
  }
  const minutes = (name, fallback) => Number(process.env[name] ?? fallback) * 60_000;
  const held = await runTransfers(pages, index, options, {
    down: () => outage(latestPublished(index)),
    transfer: (t, { timeoutMs }) => inChild(t, timeoutMs),
    rootMs: minutes('ATLAS_ROOT_MINUTES', 180),
    budgetMs: minutes('ATLAS_RUN_MINUTES', 300),
  });
  if (!held) process.exit(2);
  writeHeld(held);
  process.exit(held.length ? 1 : 0);
}
