#!/usr/bin/env node
// The pull-request gate for every group whose cid, schema, or tables changed relative to
// where the branch left origin/main (or every group with --all). Nothing is resolved by path: public gateways do not
// resolve paths reliably for content they do not pin.
//   0. For every changed group unless `--all` is passed or that exact `{cid, schema}` was already
//      published in `index.json` on `origin/main`, the group key must not be `seed` and its
//      `schema` CID must match the latest data-group schema in the live lexicon manifest
//      (ELEPHANT_SCHEMA_MANIFEST_URL, default https://lexicon.elephant.xyz/api/manifest), failing
//      fast before downloading the archive.
//   1. The archive is downloaded by root (`/ipfs/<cid>?format=car`) from the first gateway that
//      answers with a CAR whose root block is the cid and hashes to it (an empty or root-less
//      2xx counts as that gateway failing), streamed to disk, and `elephant-cli validate` runs on it: every block must hash
//      to its CID and all six checks (integrity, root, index, graph, lexicon, orphans) must be
//      clean. The error CSV is left at ATLAS_VALIDATION_CSV for the workflow to upload.
//   2. Every DataGroupIndex record is packed and uses the page schema. Legacy CountyIndex
//      entries can stand alone or carry a Seed matching the property CID.
//   3. The schema block is fetched by CID, hashed, and must be a data-group JSON Schema.
//   4. The tables block is fetched by CID, hashed, must be a CountyTables whose county_root is
//      the cid, and every part of every table must serve its root block by its own CID (`?format=raw`, hashed).
//      An archive with several shards is downloaded faster: its root block by CID (hashed), then
//      every shard's subtree (`/ipfs/<shard cid>?format=car`, root checked and hashed) with
//      ATLAS_FETCH_PARALLEL requests at a time (default 32), written into one CAR rooted at the
//      cid. Gateways walk a DAG block by block, so one stream per archive is the bottleneck for
//      archives of millions of small blocks; parallel shard requests add up. The CLI then checks
//      every block of the assembled CAR exactly as before.
//      A group with `car` (the same archive as one CARv1 file, by its own CID) is downloaded as that
//      file in one request instead: its roots must include the cid and the root block must hash to
//      it, and the CLI checks every block and that the DAG is complete, so the file is trusted no
//      more than a gateway export.
//      A gateway walks a DAG block by block, about 5 a
//      second, so a shard of 5,000 records takes 35 to 60 minutes whatever its size, and a
//      dropped export starts over. With a private gateway, which takes any number of requests, a
//      DataGroupIndex is checked record by record instead: the root
//      and shard blocks by CID, then every record by its own CID, ATLAS_RECORD_PARALLEL at a time
//      (default 128), in batches, each a CAR with an index of its own that the CLI checks like any
//      other. Records the group on main already holds under the same schema passed this gate
//      before and are not downloaded again.
// Gateways: first that answers wins, a 429 puts a gateway on cooldown, the gateway that answered
// last is tried first. One deadline (ATLAS_GATEWAY_DEADLINE_MINUTES) for the archive (per shard
// when it is fetched by shard) and another for the schema and tables.
// The CAR is deleted after the checks. The CLI comes from ELEPHANT_CLI (default: elephant-cli).
import { spawnSync } from 'node:child_process';
import { createReadStream, createWriteStream, statSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { CarBlockIterator, CarWriter } from '@ipld/car';
import { code as DAG_JSON, decode, encode } from '@ipld/dag-json';
import { CID } from 'multiformats/cid';
import { sha256 } from 'multiformats/hashes/sha2';
import { isPackageList, packagesOf } from './packages.mjs';
import { tableParts } from './tables.mjs';
import { createCarFile, openCar } from './car-file.mjs';
import { DOWNLOAD_ATTEMPTS, dropBackoffMs, gatewayClient, gatewayList, privateGateways, withGatewayToken } from './gateways.mjs';
import { baseRef, changedGroups, git, indexAt, pagesAt, pool, readPages, refExists, sleep } from './lib.mjs';

const CLI = process.env.ELEPHANT_CLI ?? 'elephant-cli';
const CSV = process.env.ATLAS_VALIDATION_CSV ?? 'validation-errors.csv';
const DEADLINE_MS = Number(process.env.ATLAS_GATEWAY_DEADLINE_MINUTES ?? 20) * 60_000;
const PARALLEL = Number(process.env.ATLAS_FETCH_PARALLEL ?? 32);
const RECORD_PARALLEL = Number(process.env.ATLAS_RECORD_PARALLEL ?? 128);
// ponytail: batches by count, not bytes: a record is about 2 MB with scanned documents, else some kilobytes.
const recordBatch = (key) => (normalizeGroupName(key) === 'mortgage' ? 1_000 : 25_000);
const ROOT_PROBE_MS = 2 * 60_000;
// Filebase can take 55 s to find a block only the author's node has, and hours to export a large shard.
const BLOCK_REQUEST_MS = 90_000;
const CAR_REQUEST_MS = 180 * 60_000;
const RECORD_REQUEST_MS = 5 * 60_000;
const MANIFEST_URL = process.env.ELEPHANT_SCHEMA_MANIFEST_URL || 'https://lexicon.elephant.xyz/api/manifest';
const MANIFEST_ATTEMPTS = 4;
const MAX_RETRY_AFTER_MS = 60_000;

/** Normalize a data-group name or Atlas group key for case/punctuation-insensitive matching (e.g. `HOA_` <-> `hoa`). */
export function normalizeGroupName(name) {
  return String(name ?? '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
}

function parseRetryAfterMs(header, now = Date.now) {
  if (!header) return null;
  const trimmed = String(header).trim();
  const seconds = Number(trimmed);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(Math.ceil(seconds * 1_000), MAX_RETRY_AFTER_MS);
  const at = Date.parse(trimmed);
  if (Number.isFinite(at)) return Math.min(Math.max(0, at - now()), MAX_RETRY_AFTER_MS);
  return null;
}

/** Fetch and validate the live lexicon schema manifest with bounded retries for transient gateway errors. */
export async function fetchSchemaManifest(
  url = MANIFEST_URL,
  { fetchFn = fetch, attempts = MANIFEST_ATTEMPTS, sleepFn = sleep, now = Date.now } = {},
) {
  let lastError;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    let res;
    let bodyText;
    try {
      res = await fetchFn(url, {
        headers: { accept: 'application/json', 'cache-control': 'no-cache' },
        signal: AbortSignal.timeout(30_000),
      });
      if (!res.ok) {
        const error = new Error(`lexicon manifest ${url}: HTTP ${res.status}`);
        const retryable = res.status === 429 || res.status >= 500;
        if (retryable && attempt < attempts) {
          lastError = error;
          const waitMs = parseRetryAfterMs(res.headers?.get?.('retry-after'), now) ?? 1_000 * 2 ** (attempt - 1);
          await sleepFn(waitMs);
          continue;
        }
        throw error;
      }
      // Read the body inside the transport retry block so mid-stream drops/timeouts are retried.
      bodyText = await res.text();
    } catch (e) {
      if (e.message?.startsWith(`lexicon manifest ${url}: HTTP `)) throw e;
      lastError = new Error(`lexicon manifest ${url}: ${e.message}`);
      if (attempt < attempts) {
        await sleepFn(1_000 * 2 ** (attempt - 1));
        continue;
      }
      throw lastError;
    }

    let manifest;
    try {
      manifest = JSON.parse(bodyText);
    } catch (e) {
      throw new Error(`lexicon manifest ${url}: invalid JSON (${e.message})`);
    }
    if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) {
      throw new Error(`lexicon manifest ${url}: invalid JSON shape`);
    }
    const entries = Object.values(manifest);
    const valid =
      entries.length > 0 &&
      entries.every((e) => {
        if (!e || typeof e !== 'object' || typeof e.ipfsCid !== 'string' || !e.ipfsCid.length) return false;
        if (!['class', 'relationship', 'dataGroup'].includes(e.type)) return false;
        try {
          CID.parse(e.ipfsCid);
          return true;
        } catch {
          return false;
        }
      });
    if (!valid) throw new Error(`lexicon manifest ${url}: invalid entry shape`);
    // Validate data-group invariants (non-empty, no normalized name collisions) immediately.
    latestDataGroups(manifest);
    return manifest;
  }
  throw lastError;
}

/** Index the latest data-group schemas from a lexicon manifest by normalized name and by CID. */
export function latestDataGroups(manifest) {
  const byName = new Map();
  const byCid = new Map();
  for (const [name, entry] of Object.entries(manifest)) {
    if (entry?.type !== 'dataGroup') continue;
    try {
      CID.parse(entry.ipfsCid);
    } catch {
      throw new Error(`lexicon manifest dataGroup ${JSON.stringify(name)} has invalid CID ${JSON.stringify(entry.ipfsCid)}`);
    }
    const normalized = normalizeGroupName(name);
    if (!normalized) throw new Error(`lexicon manifest dataGroup ${JSON.stringify(name)} normalizes to an empty key`);
    const existing = byName.get(normalized);
    if (existing && existing.cid !== entry.ipfsCid) {
      throw new Error(
        `lexicon manifest has conflicting dataGroup entries for ${JSON.stringify(normalized)}: ${existing.name} (${existing.cid}) vs ${name} (${entry.ipfsCid})`,
      );
    }
    byName.set(normalized, { name, cid: entry.ipfsCid });
    const names = byCid.get(entry.ipfsCid) ?? [];
    names.push(name);
    byCid.set(entry.ipfsCid, names);
  }
  if (byName.size === 0) throw new Error('lexicon manifest contains no dataGroup entries');
  const seedCid = byName.get('seed')?.cid;
  for (const [normalized, entry] of byName) {
    if (normalized !== 'seed' && entry.cid === seedCid) {
      throw new Error(
        `lexicon manifest maps non-Seed dataGroup ${JSON.stringify(entry.name)} to Seed CID ${seedCid}`,
      );
    }
  }
  return { byName, byCid, seedCid };
}

/** Run the CLI on a CAR; returns { ok, report } where report is the CLI's stdout/stderr. */
export function validateCar(file, csv, cli = CLI, run = spawnSync) {
  const r = run(cli, ['validate', file, '--output-csv', csv], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
  const report = `${r.stdout ?? ''}${r.stderr ?? ''}`.split('\n').filter((l) => l && !/browserslist|update-browserslist-db|unknown format/i.test(l)).join('\n');
  return { ok: r.status === 0, report: r.error ? `${r.error.message}\n${report}` : report };
}

async function verified(what, bytes, expectCid) {
  const digest = await sha256.digest(bytes);
  if (Buffer.compare(digest.bytes, CID.parse(expectCid).multihash.bytes) !== 0) throw new Error(`${what}: bytes do not hash to ${expectCid}`);
  return bytes;
}

function asNode(what, bytes) {
  try {
    return decode(bytes);
  } catch (e) {
    throw new Error(`${what}: not dag-json (${e.message})`);
  }
}

function require_(cond, what, msg) {
  if (!cond) throw new Error(`${what}: ${msg}`);
}

/**
 * Stream a CAR to `file` from a gateway whose CAR actually carries the hashed root `cid`; loop until
 * one does or the deadline passes. By default the CAR is the gateway's export `<cid>?format=car`;
 * with `path` it is a file the gateway serves as-is (a page's `car`, a single-file copy).
 * A body the gateway drops partway ("terminated", ECONNRESET) is retried up to DOWNLOAD_ATTEMPTS
 * times, from the next gateway, with a backoff. A `path` download resumes with
 * `Range: bytes=<bytes on disk>-` when the gateway answers 206 from exactly that byte, else starts
 * over; an export (`?format=car`) is always retried whole. The checks below and the CLI read the
 * finished file either way.
 */
async function downloadCar(gw, cid, file, d, path) {
  const pause = d.sleep ?? sleep;
  let drops = 0;
  let resumeFrom = 0; // bytes of `path` already on disk from a dropped download
  for (;;) {
    const headers = path ? (resumeFrom ? { range: `bytes=${resumeFrom}-` } : {}) : { accept: 'application/vnd.ipld.car' };
    const { res, url } = await gw.get(path ?? `${cid}?format=car`, { headers, requestMs: CAR_REQUEST_MS });
    const resumed = resumeFrom > 0 && res.status === 206 && Number(/^bytes (\d+)-/.exec(res.headers.get('content-range') ?? '')?.[1]) === resumeFrom;
    if (resumeFrom && !resumed) {
      d.log(`${url}: range request from byte ${resumeFrom} answered with HTTP ${res.status}${res.status === 206 ? ` (content-range ${res.headers.get('content-range')})` : ''}; downloading from byte 0`);
      resumeFrom = 0;
      // Another range than asked for: ask again for the whole file. A 200 is the whole file.
      if (res.status === 206) {
        await res.body?.cancel();
        continue;
      }
    }
    try {
      await pipeline(Readable.fromWeb(res.body), createWriteStream(file, { flags: resumed ? 'a' : 'w' }));
    } catch (e) {
      if (++drops >= DOWNLOAD_ATTEMPTS) throw e;
      const have = statSync(file, { throwIfNoEntry: false })?.size ?? 0;
      resumeFrom = path ? have : 0;
      d.log(`${url}: download dropped at ${have} bytes (${e.message}); retry ${drops}/${DOWNLOAD_ATTEMPTS - 1}${resumeFrom ? `, resuming from byte ${resumeFrom}` : ' from byte 0'}`);
      gw.rotate(url);
      await pause(dropBackoffMs(drops));
      continue;
    }
    resumeFrom = 0;
    const size = statSync(file).size;
    let problem;
    if (!size) problem = 'empty body';
    else {
      try {
        const reader = await openCar(file);
        try {
          const roots = (await reader.getRoots()).map(String);
          const block = await reader.get(CID.parse(cid));
          if (!roots.includes(cid)) problem = `CAR roots are [${roots.join(', ')}]`;
          else if (!block) problem = 'root block missing from the CAR';
          else await verified(url, block.bytes, cid);
        } finally {
          await reader.close();
        }
      } catch (e) {
        problem = e.message.startsWith(url) ? e.message.slice(url.length + 2) : `not a CAR (${e.message})`;
      }
    }
    if (!problem) return { url, size };
    d.log(`${url}: ${problem} (${size} bytes)`);
    gw.reject(url);
  }
}

/**
 * The archive's root block, hashed and decoded; undefined when no gateway serves it within
 * ROOT_PROBE_MS. Retried with the gateway client, so a 429 cools a gateway down instead of
 * sending a large archive to the single-stream download.
 */
async function rootIndex(cid, d) {
  try {
    const probe = gatewayClient({ gateways: d.gateways, fetch: d.fetch, deadlineMs: Math.min(d.deadlineMs, ROOT_PROBE_MS), sleep: d.sleep, now: d.now, log: d.log });
    const { bytes } = await fetchBlock(probe, cid);
    return { bytes, node: decode(bytes) };
  } catch {
    return undefined;
  }
}

/**
 * Download every shard's subtree as its own CAR, `d.parallel` at a time, then write one CAR rooted
 * at `cid`: the root block, then each shard CAR's blocks in shard order. A block two shards share
 * appears twice, which a CAR allows. The CLI hashes every block of the result.
 */
async function downloadByShard(gw, cid, index, file, d) {
  const shards = index.node.shards.map(String);
  const dir = dirname(file);
  const parts = new Array(shards.length);
  let next = 0;
  let done = 0;
  const worker = async () => {
    for (;;) {
      const i = next++;
      if (i >= shards.length) return;
      parts[i] = join(dir, `shard-${i}.car`);
      // Each shard gets its own gateway client, so the retry deadline bounds one shard, not the whole archive.
      await downloadCar(d.newClient(), shards[i], parts[i], d);
      if (++done % 25 === 0 || done === shards.length) d.log(`downloaded ${done}/${shards.length} shard CARs`);
    }
  };
  await Promise.all(Array.from({ length: Math.min(d.parallel, shards.length) }, worker));
  const root = CID.parse(cid);
  const { writer, out } = CarWriter.create([root]);
  const written = pipeline(Readable.from(out), createWriteStream(file));
  await writer.put({ cid: root, bytes: index.bytes });
  for (const part of parts) {
    for await (const blk of await CarBlockIterator.fromIterable(createReadStream(part))) await writer.put(blk);
    await rm(part, { force: true });
  }
  await writer.close();
  await written;
  return { url: `${d.gateways[0]}/ipfs/${cid} (root block + ${shards.length} shard CARs, ${Math.min(d.parallel, shards.length)} at a time)`, size: statSync(file).size };
}

/**
 * The page's `car` file when it has one (one request; the CLI still hashes every block and checks
 * the DAG is complete), else shard by shard when the archive has several shards and
 * parallel fetches are enabled, else the whole CAR by root.
 */
async function downloadArchive(gw, cid, file, d, car) {
  if (car) return downloadCar(gw, cid, file, d, car);
  if (d.parallel > 1) {
    const index = await rootIndex(cid, d);
    if (['CountyIndex', 'DataGroupIndex'].includes(index?.node?.label) && Array.isArray(index.node.shards) && index.node.shards.length > 1) return downloadByShard(gw, cid, index, file, d);
    d.log(index ? `archive ${cid}: root has no multiple shards; downloading the whole CAR` : `archive ${cid}: root block not served within ${ROOT_PROBE_MS / 60_000} min; downloading the whole CAR`);
  }
  return downloadCar(gw, cid, file, d);
}

const isLink = (l) => CID.asCID(l)?.code === DAG_JSON;

/** A hashed dag-json block by CID, in its only valid encoding: the CLI, which rejects any other, sees the index of a batch only. */
async function indexNode(gw, cid, what) {
  const { bytes } = await fetchBlock(gw, cid);
  const node = asNode(what, bytes);
  require_(node?.label === 'CountyIndex' || Buffer.compare(encode(node), bytes) === 0, what, 'not canonical dag-json');
  return { node, bytes };
}

/** The record CIDs that `index`, the root of the DataGroupIndex `cid`, lists in its shard blocks. As strict as the CLI. */
async function recordsOf(gw, cid, schema, index, d) {
  require_(index.version === 2 && Object.keys(index).length === 5 && isLink(CID.parse(cid)), `archive ${cid}`, 'expected a DAG-JSON DataGroupIndex version 2 with only label, version, schema, count and shards');
  require_(index.schema === schema, `archive ${cid}`, `schema ${index.schema} disagrees with page schema ${schema}`);
  require_(Array.isArray(index.shards) && index.shards.length > 0 && index.shards.every(isLink), `archive ${cid}`, 'expected a nonempty array of shard links');
  const shards = new Array(index.shards.length);
  let count = 0;
  await pool(index.shards.map((link, s) => async () => {
    const where = `archive ${cid} shard ${s}`;
    const { node: shard, bytes } = await indexNode(gw, String(link), where);
    require_(Array.isArray(shard.groups) && shard.groups.length > 0 && Object.keys(shard).length === 1 && shard.groups.every(isLink), where, 'expected only a nonempty array of group links');
    require_((count += shard.groups.length) <= index.count, where, `more records than the count ${index.count}`);
    // The strings of the JSON itself: String(cid) builds a rope of about 1 KB, too much for millions (see car-file.mjs).
    shards[s] = JSON.parse(Buffer.from(bytes).toString()).groups.map((l) => l['/']);
  }), d.parallel);
  require_(index.count === count, `archive ${cid}`, `count ${index.count} disagrees with ${count} records`);
  return shards.flat();
}

/** The packages of the package list `cid` as [{ name, cid, count, records }]. No record may be in two of them. */
async function listedPackages(gw, cid, schema, d) {
  const what = `package list ${cid}`;
  const node = asNode(what, (await fetchBlock(gw, cid)).bytes);
  let packages;
  try {
    packages = packagesOf(node, schema);
  } catch (e) {
    throw new Error(`${what}: ${e.message}`);
  }
  const holder = new Map();
  for (const p of packages) {
    p.records = await recordsOf(gw, p.cid, schema, (await indexNode(gw, p.cid, `archive ${p.cid}`)).node, d);
    require_(p.records.length === p.count, what, `package ${p.name} has ${p.records.length} records, listed with ${p.count}`);
    for (const r of p.records) {
      require_((holder.get(r) ?? p.name) === p.name, what, `record ${r} is in packages ${holder.get(r)} and ${p.name}`);
      holder.set(r, p.name);
    }
  }
  return packages;
}

/** The records of the group on main. They only save work, so they get as long as a root probe; undefined when they cannot be read. */
async function publishedRecords(cid, schema, d) {
  try {
    const gw = d.newClient(ROOT_PROBE_MS);
    if (isPackageList(cid)) return (await listedPackages(gw, cid, schema, d)).flatMap((p) => p.records);
    return await recordsOf(gw, cid, schema, (await indexNode(gw, cid, `archive ${cid}`)).node, d);
  } catch (e) {
    d.log(`cannot compare with main: ${e.message}`);
    return undefined;
  }
}

/** Download `records` by CID, `d.recordParallel` at a time, into one CAR with a DataGroupIndex of only them. */
async function downloadRecords(records, schema, file, d) {
  const dagJson = async (node) => {
    const bytes = encode(node);
    return { cid: CID.createV1(DAG_JSON, await sha256.digest(bytes)), bytes };
  };
  const shard = await dagJson({ groups: records.map((c) => CID.parse(c)) });
  const root = await dagJson({ label: 'DataGroupIndex', version: 2, schema, count: records.length, shards: [shard.cid] });
  const car = createCarFile(file, root.cid);
  try {
    for (const { cid, bytes } of [root, shard]) car.put(cid, bytes);
    await pool(records.map((cid) => async () => {
      for (const blk of await fetchRecord(d.newClient(), cid, d)) car.put(blk.cid, blk.bytes);
    }), d.recordParallel);
  } finally {
    car.close();
  }
  return { cid: String(root.cid), url: `${records.length} records by CID`, size: statSync(file).size };
}

/** A hashed, decoded block out of the local CAR. */
async function carNode(reader, cid, what) {
  const block = await reader.get(CID.parse(cid));
  require_(block, what, `block ${cid} is not in the CAR`);
  return asNode(what, await verified(what, block.bytes, cid));
}

/** A raw block by CID from the gateways, hashed. A dropped body or wrong bytes count as that gateway failing. */
async function fetchBlock(gw, cid) {
  for (let attempt = 1; ; attempt++) {
    const { res, url } = await gw.get(`${cid}?format=raw`, { headers: { accept: 'application/vnd.ipld.raw' }, requestMs: BLOCK_REQUEST_MS });
    try {
      return { url, bytes: await verified(url, new Uint8Array(await res.arrayBuffer()), cid) };
    } catch (e) {
      if (attempt >= DOWNLOAD_ATTEMPTS) throw e;
      gw.reject(url);
    }
  }
}

/**
 * The blocks of one record, exported by its CID; the CLI hashes them. A dropped or unusable body is
 * asked for again: all exports drop together when the private gateway restarts, and the public ones
 * allow only some requests a minute, so it gets a pause and a second chance before they are tried.
 */
async function fetchRecord(gw, cid, d) {
  for (let attempt = 1; ; attempt++) {
    const { res, url } = await gw.get(`${cid}?format=car`, { headers: { accept: 'application/vnd.ipld.car' }, requestMs: RECORD_REQUEST_MS });
    try {
      const blocks = [];
      for await (const blk of await CarBlockIterator.fromBytes(new Uint8Array(await res.arrayBuffer()))) blocks.push(blk);
      const root = blocks.find((blk) => blk.cid.equals(CID.parse(cid)));
      require_(root, url, 'root block missing from the CAR');
      await verified(url, root.bytes, cid);
      return blocks;
    } catch (e) {
      if (attempt >= DOWNLOAD_ATTEMPTS) throw e;
      d.log(`${url}: ${e.message}; retry ${attempt}/${DOWNLOAD_ATTEMPTS - 1}`);
      if (attempt > 1) gw.reject(url);
      await (d.sleep ?? sleep)(dropBackoffMs(attempt));
    }
  }
}

/**
 * Whether `target` (`{ path, key, cid, schema }`) ever appeared in a published `index.json` on
 * `base`'s first-parent history. Only an entry that reached `index.json` counts as published;
 * a county PR that merged and was later withdrawn before entering `index.json` does not qualify.
 */
export function wasPublishedInIndex(root, { path, key, cid, schema }, base = 'origin/main') {
  const matchesEntry = (text) => {
    if (!text) return false;
    let index;
    try {
      index = JSON.parse(text);
    } catch {
      return false;
    }
    const county = (index?.counties ?? []).find((c) => `counties/${c.state}/${c.county}.json` === path);
    const g = county?.groups?.[key];
    return Boolean(g && g.cid === cid && g.schema === schema);
  };

  if (matchesEntry(indexAt(base, root))) return true;

  let shas;
  try {
    shas = git(root, 'log', '--first-parent', '--format=%H', `-S${cid}`, base, '--', 'index.json')
      .split('\n')
      .filter(Boolean);
  } catch {
    return false;
  }
  if (!shas.length) return false;

  const checked = new Set();
  for (const sha of shas) {
    checked.add(sha);
    if (matchesEntry(indexAt(sha, root))) return true;
  }

  // Also check any intervening index.json commits on `base` in case `schema` changed while `cid` stayed listed.
  const allShas = git(root, 'log', '--first-parent', '--format=%H', base, '--', 'index.json')
    .split('\n')
    .filter(Boolean);
  for (const sha of allShas) {
    if (checked.has(sha)) continue;
    if (matchesEntry(indexAt(sha, root))) return true;
  }
  return false;
}

/**
 * Whether a changed group requires the latest published lexicon schema: enforced for every group
 * unless `--all` is passed OR that exact `{ path, key, cid, schema }` has already been published
 * in `index.json` on `origin/main` (covering both backfills on published archives and manual
 * rollbacks, while never exempting merged-but-not-yet-indexed archives).
 */
export function requiresLatestSchema(target, basePages, { all = false, root, base = 'origin/main', wasPublished } = {}) {
  if (all) return false;
  if (!basePages) {
    throw new Error('origin/main baseline is unavailable; run `git fetch origin main` or pass `--all`');
  }
  const published = wasPublished ? wasPublished(target) : root ? wasPublishedInIndex(root, target, base) : false;
  return !published;
}

/** Parse a block out of the already CLI-verified local CAR as plain JSON without instantiating CID links. */
async function readCarJson(reader, cid, what) {
  const block = await reader.get(CID.parse(cid));
  require_(block, what, `block ${cid} is not in the CAR`);
  try {
    return JSON.parse(Buffer.from(block.bytes).toString('utf8'));
  } catch (e) {
    throw new Error(`${what}: not JSON (${e.message})`);
  }
}

/**
 * Check every embedded data-group root block for a property entry so each root's `label` matches
 * its indexed schema CID. Deduplication uses a compact 1-byte-per-block bitmask indexed by
 * `reader.slotOf(rootCid)` so multi-million-property counties never allocate CID string Sets.
 */
async function checkEmbeddedLabels(reader, where, prop, expectedLabelByCid, verifiedMask) {
  for (const [groupCid, target] of Object.entries(prop.data_groups ?? {})) {
    const expected = expectedLabelByCid.get(groupCid);
    if (!expected) continue;
    const rootCid = target?.toString();
    require_(rootCid, where, `data_groups.${groupCid} is missing a link`);
    const slot = reader.slotOf(rootCid);
    if (slot !== undefined && (verifiedMask[slot] & expected.bit) !== 0) continue;
    const rootNode = await readCarJson(reader, rootCid, `${where} group ${groupCid}`);
    require_(typeof rootNode?.label === 'string', `${where} group ${groupCid}`, 'missing `label`');
    require_(
      normalizeGroupName(rootNode.label) === expected.label,
      `${where} group ${groupCid}`,
      `embedded root label is ${JSON.stringify(rootNode.label)}, expected ${JSON.stringify(expected.label)}`,
    );
    if (slot !== undefined) verifiedMask[slot] |= expected.bit;
  }
}

/** Check the archive that `download` writes into a file: { cid, url, size }. */
async function verifyArchive(download, schema, d, latest, expectedGroupName) {
  // 1. The archive, then the CLI.
  const dir = await mkdtemp(join(tmpdir(), 'atlas-verify-'));
  const file = join(dir, 'archive.car');
  try {
    const { cid, url, size } = await download(file);
    d.log(`downloaded ${url} (${size} bytes, root block verified)`);
    const { ok, report } = d.validateCar(file);
    d.log(report);
    require_(ok, `archive ${cid}`, `elephant-cli validate failed; see ${d.csv}`);

    // 2. Shape, schema claims, and embedded root labels across every shard in the local CAR.
    const reader = await openCar(file);
    try {
      const roots = (await reader.getRoots()).map(String);
      require_(roots.includes(cid), `archive ${cid}`, `CAR roots are [${roots.join(', ')}]`);
      const index = await carNode(reader, cid, `archive ${cid}`);
      const single = index.label === 'DataGroupIndex';
      if (single) {
        require_(index.version === 2, `archive ${cid}`, 'expected DataGroupIndex version 2');
        require_(index.schema === schema, `archive ${cid}`, `schema ${index.schema} disagrees with page schema ${schema}`);
        require_(Number.isSafeInteger(index.count) && index.count > 0, `archive ${cid}`, 'invalid group count');
      }
      require_(single || index.label === 'CountyIndex', `archive ${cid}`, `label is ${JSON.stringify(index.label)}, expected CountyIndex or DataGroupIndex`);
      require_(Array.isArray(index.shards) && index.shards.length > 0, `archive ${cid}`, 'missing non-empty `shards`');

      const allowedCids = latest ? new Set([schema, latest.seedCid]) : null;
      const expectedLabelByCid = latest
        ? new Map([
            [schema, { label: expectedGroupName, bit: 1 }],
            [latest.seedCid, { label: 'seed', bit: 2 }],
          ])
        : null;
      const verifiedMask = latest ? new Uint8Array(reader.size) : null;

      let totalProperties = 0;
      for (let s = 0; s < index.shards.length; s++) {
        const shard = await carNode(reader, index.shards[s].toString(), `archive ${cid} shard ${s}`);
        if (single) {
          const where = `archive ${cid} shard ${s}`;
          require_(Array.isArray(shard.groups) && shard.groups.length > 0 && Object.keys(shard).length === 1, where, 'expected a nonempty groups array');
          for (const [i, target] of shard.groups.entries()) {
            const record = `${where} record ${i}`;
            require_(CID.asCID(target), record, 'expected a group link');
            const root = await readCarJson(reader, target.toString(), record);
            require_(root?.entities && typeof root.entities === 'object' && !Array.isArray(root.entities), record, 'expected a packed group');
            require_(typeof root.label === 'string', record, 'missing label');
            if (expectedGroupName) {
              require_(normalizeGroupName(root.label) === expectedGroupName, record,
                `embedded root label is ${JSON.stringify(root.label)}, expected ${JSON.stringify(expectedGroupName)}`);
            }
          }
          totalProperties += shard.groups.length;
          continue;
        }
        require_(Array.isArray(shard.properties) && shard.properties.length > 0, `archive ${cid} shard ${s}`, 'missing non-empty `properties`');
        for (let p = 0; p < shard.properties.length; p++) {
          const prop = shard.properties[p];
          const where = s === 0 && p === 0 ? `archive ${cid} property 0` : `archive ${cid} shard ${s} property ${p}`;
          // An entry is keyed by its property (Seed) or, for a standalone group, by the group itself.
          const propCid = prop.property_cid?.toString();
          require_(!(propCid && prop.group_cid), where, 'ambiguous legacy entry');
          const seedless = propCid === undefined && prop.group_cid !== undefined;
          const entryCid = (prop.property_cid ?? prop.group_cid)?.toString();
          require_(entryCid, where, 'missing `property_cid` or `group_cid`');
          if (s === 0 && p === 0) {
            const property = await carNode(reader, entryCid, where);
            require_(typeof property.label === 'string', where, 'missing `label`');
          }
          const dataGroups = Object.keys(prop.data_groups ?? {});
          require_(dataGroups.includes(schema), where, `data_groups keys are [${dataGroups.join(', ')}]; the page claims schema ${schema}`);
          if (seedless) {
            require_(
              dataGroups.length === 1,
              where,
              `a Seedless entry must carry exactly one data group; data_groups keys are [${dataGroups.join(', ')}]`,
            );
            const groupTarget = prop.data_groups[schema]?.toString();
            require_(
              groupTarget === entryCid,
              where,
              `data_groups.${schema} (${groupTarget}) does not match group_cid (${entryCid})`,
            );
          }
          if (allowedCids && seedless) {
            await checkEmbeddedLabels(reader, where, prop, expectedLabelByCid, verifiedMask);
          } else if (allowedCids) {
            const disallowed = dataGroups.filter((groupCid) => !allowedCids.has(groupCid));
            if (disallowed.length > 0) {
              const details = disallowed.map((groupCid) => {
                const other = latest.byCid.get(groupCid);
                return other ? `${groupCid} (unexpected group ${other.join('/')})` : `${groupCid} (outdated)`;
              });
              throw new Error(`${where}: data_groups carries disallowed schema CID(s) [${details.join(', ')}]`);
            }
            const seedTarget = prop.data_groups?.[latest.seedCid]?.toString();
            require_(seedTarget, where, `data_groups is missing current Seed schema ${latest.seedCid}`);
            require_(
              seedTarget === propCid,
              where,
              `Seed data_groups.${latest.seedCid} (${seedTarget}) does not match property_cid (${propCid})`,
            );
            await checkEmbeddedLabels(reader, where, prop, expectedLabelByCid, verifiedMask);
          }
          totalProperties++;
        }
      }
      if (single) require_(index.count === totalProperties, `archive ${cid}`, `count ${index.count} disagrees with ${totalProperties} records`);
      d.log(`archive ${cid}: ${index.label}, ${index.shards.length} shard(s), ${totalProperties} ${single ? 'groups' : 'property/properties'} carry schema ${schema}`);
    } finally {
      await reader.close();
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

/** `base` is the same group as main publishes it, if it does. */
export async function verifyGroup({ cid, schema, tables, car, key, base }, deps = {}) {
  const d = {
    fetch: withGatewayToken(),
    gateways: gatewayList(),
    deadlineMs: DEADLINE_MS,
    validateCar: (file) => validateCar(file, CSV),
    csv: CSV,
    log: console.log,
    sleep: undefined,
    now: undefined,
    parallel: PARALLEL,
    byRecord: privateGateways().length > 0,
    recordParallel: RECORD_PARALLEL,
    recordBatch: recordBatch(key),
    requireLatest: true,
    ...deps,
  };

  let latest = null;
  let expectedGroupName = null;
  if (d.requireLatest) {
    const manifest = d.manifest ?? (await fetchSchemaManifest(MANIFEST_URL, { fetchFn: d.fetch, sleepFn: d.sleep, now: d.now }));
    latest = latestDataGroups(manifest);
    require_(typeof key === 'string' && key.trim().length > 0, `schema ${schema}`, 'group key is required for latest-schema validation');
    const normalizedKey = normalizeGroupName(key);
    require_(normalizedKey !== 'seed', `group ${key}`, 'Seed cannot be registered as a top-level group');
    const expected = latest.byName.get(normalizedKey);
    require_(expected, `group ${key}`, 'no matching dataGroup in latest lexicon manifest');
    expectedGroupName = normalizedKey;
    if (schema !== expected.cid) {
      const otherNames = latest.byCid.get(schema);
      const detail = otherNames
        ? `schema ${schema} belongs to ${otherNames.join('/')} rather than ${expected.name} (${expected.cid})`
        : `schema ${schema} is outdated; latest lexicon manifest requires ${expected.cid} (${expected.name})`;
      throw new Error(`group ${key}: ${detail}`);
    }
  }

  const limited = new Map(); // one client's 429 holds for every parallel download
  const newClient = (deadlineMs = d.deadlineMs) => gatewayClient({ limited, gateways: d.gateways, fetch: d.fetch, deadlineMs, sleep: d.sleep, now: d.now, log: d.log });
  const gw = newClient();
  d.newClient = newClient;

  // 1 + 2. The archive: with a private gateway a DataGroupIndex in batches of its new records, any other as a whole.
  const check = (download) => verifyArchive(download, schema, d, latest, expectedGroupName);
  const packages = isPackageList(cid) ? await listedPackages(gw, cid, schema, d) : undefined;
  require_(!(packages && car), `group ${key}`, 'a package list cannot have `car`');
  if (packages) d.log(`package list ${cid}: ${packages.map((p) => `${p.name} (${p.count})`).join(', ')}`);
  const index = d.byRecord && !car && !packages ? (await indexNode(gw, cid, `archive ${cid}`)).node : undefined;
  if (index?.label === 'DataGroupIndex' || (packages && d.byRecord)) {
    const records = packages ? packages.flatMap((p) => p.records) : await recordsOf(gw, cid, schema, index, d);
    const known = new Set(base?.schema === schema ? await publishedRecords(base.cid, schema, d) : undefined);
    const fresh = [...new Set(records)].filter((c) => !known.has(c));
    d.log(`archive ${cid}: ${records.length} records, ${fresh.length} of them not on main`);
    for (let i = 0; i < fresh.length; i += d.recordBatch) {
      await check((file) => downloadRecords(fresh.slice(i, i + d.recordBatch), schema, file, d));
      d.log(`checked ${Math.min(i + d.recordBatch, fresh.length)}/${fresh.length} records`);
    }
  } else {
    for (const { cid: archive } of packages ?? [{ cid }]) await check(async (file) => ({ cid: archive, ...(await downloadArchive(gw, archive, file, d, car)) }));
  }

  // 3. The schema, by CID. A new client: the archive may have used up the deadline of the first.
  const blocks = newClient();
  const schemaBlock = await fetchBlock(blocks, schema);
  let schemaDoc;
  try {
    schemaDoc = JSON.parse(Buffer.from(schemaBlock.bytes).toString('utf8'));
  } catch (e) {
    throw new Error(`${schemaBlock.url}: not JSON (${e.message})`);
  }
  require_(schemaDoc?.properties?.label && schemaDoc?.properties?.relationships, schemaBlock.url, 'not a data-group schema: `properties` must have `label` and `relationships`');
  d.log(`fetched ${schemaBlock.url} (${schemaBlock.bytes.length} bytes): data-group schema`);

  // 4. The tables root and every part, by CID.
  const tablesBlock = await fetchBlock(blocks, tables);
  const tablesNode = asNode(tablesBlock.url, tablesBlock.bytes);
  let parts;
  try {
    parts = tableParts(tablesNode, tables, cid);
  } catch (e) {
    throw new Error(`${tablesBlock.url}: ${e.message}`);
  }
  d.log(`fetched ${tablesBlock.url} (${tablesBlock.bytes.length} bytes): CountyTables for ${cid}, ${Object.keys(tablesNode.tables).length} table(s)`);
  const missing = [];
  let checked = 0;
  for (const { path, cid: partCid } of parts) {
    try {
      // Public gateways may refuse a plain file request but serve its hashed root block.
      await fetchBlock(blocks, partCid);
      checked++;
    } catch (e) {
      missing.push(`${path} ${partCid}`);
      d.log(`part ${path} ${partCid}: ${e.message}`);
    }
  }
  d.log(`checked ${checked} part(s) by CID${missing.length ? `, ${missing.length} unavailable` : ''}`);
  require_(!missing.length, `tables ${tables}`, `part(s) not available from any gateway: ${missing.join(', ')}`);
}

/** Resolve the publication-history ref once (`origin/main` when available, else `fallback`). */
export function publicationBaseRef(root, fallback = 'origin/main') {
  if (refExists(root, 'origin/main')) {
    return git(root, 'rev-parse', 'origin/main').trim();
  }
  return fallback;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const root = process.cwd();
  const all = process.argv.includes('--all');
  const base = all ? null : baseRef(root);
  const basePages = all ? null : pagesAt(base, root);
  if (!all && !basePages) {
    console.error('FAIL origin/main baseline is unavailable; run `git fetch origin main` or pass `--all`');
    process.exit(1);
  }
  const publishBase = all ? null : publicationBaseRef(root, base);
  const targets = changedGroups(readPages(root), basePages);
  if (!targets.length) console.log('no changed groups to verify');
  else console.log(`gateways, in order: ${gatewayList().join(', ')}`);

  const needsManifest = targets.some((t) => requiresLatestSchema(t, basePages, { all, root, base: publishBase }));
  let manifest = null;
  if (needsManifest) {
    try {
      manifest = await fetchSchemaManifest();
      console.log(`lexicon manifest: ${MANIFEST_URL} (${latestDataGroups(manifest).byName.size} dataGroup(s))`);
    } catch (e) {
      console.error(`FAIL lexicon manifest: ${e.message}`);
      process.exit(1);
    }
  }

  let failed = 0;
  for (const t of targets) {
    const requireLatest = requiresLatestSchema(t, basePages, { all, root, base: publishBase });
    console.log(`verifying ${t.path} group ${t.key} cid ${t.cid} schema ${t.schema} tables ${t.tables}${t.car ? ` car ${t.car}` : ''}${requireLatest ? '' : ' (backfill/rollback/all: latest-schema check skipped)'}`);
    try {
      const base = basePages?.find((p) => p.path === t.path)?.page.groups?.[t.key];
      await verifyGroup({ ...t, base }, { manifest, requireLatest });
      console.log(`ok ${t.path} group ${t.key}`);
    } catch (e) {
      failed++;
      console.error(`FAIL ${t.path} group ${t.key}: ${e.message}`);
    }
  }
  process.exit(failed ? 1 : 0);
}
