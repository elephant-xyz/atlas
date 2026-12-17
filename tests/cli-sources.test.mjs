import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import * as raw from 'multiformats/codecs/raw';
import { block, car } from './helpers.mjs';

// Run against the same binary as verify-roots, including on a workflow-only PR.
// Minimal local schemas keep this check independent of the manifest publication date.
test('the CLI resolves legacy source links and packed v2 source archives', { skip: !process.env.ELEPHANT_CLI }, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'atlas-sources-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const schema = async (value) => {
    const { cid, bytes } = await block(new TextEncoder().encode(JSON.stringify(value)), raw);
    writeFileSync(join(dir, cid + '.json'), bytes);
    return String(cid);
  };
  const key = 'source_http_request_has_source_document';
  const http = { method: 'GET', url: 'https://county.example/parcel' };
  const request = await block(http);
  const page = await block({ content: 'parcel 12345' });
  const edge = await block({ from: request.cid, to: page.cid });
  const link = (cid) => ({ type: 'object', cid, required: ['/'], properties: { '/': { type: 'string', format: 'cid' } } });
  const from = link(await schema({ type: 'object', required: ['url'] }));
  const to = link(await schema({ type: 'object', required: ['content'] }));
  const items = link(await schema({ type: 'object', required: ['from', 'to'], properties: { from, to } }));
  const manifest = {};
  for (const label of ['Seed', 'County']) {
    const relationships = { type: 'object', required: [key], properties: { [key]: { type: 'array', minItems: 1, items } } };
    const ipfsCid = await schema({ type: 'object', properties: { label: { const: label }, relationships } });
    manifest[label] = { type: 'dataGroup', ipfsCid };
  }
  writeFileSync(join(dir, 'manifest.json'), JSON.stringify(manifest));

  async function check(seedLinks, countyLinks, error) {
    const seed = await block({ label: 'Seed', relationships: seedLinks });
    const county = await block({ label: 'County', relationships: countyLinks });
    const data_groups = { [manifest.Seed.ipfsCid]: seed.cid, [manifest.County.ipfsCid]: county.cid };
    const shard = await block({ properties: [{ property_cid: seed.cid, data_groups }] });
    const index = await block({ label: 'CountyIndex', version: 1, properties: 1, shards: [shard.cid] });
    writeFileSync(join(dir, 'county.car'), await car(index.cid, [index, shard, seed, county, edge, request, page]));
    const result = spawnSync(process.env.ELEPHANT_CLI, ['--offline', '--schema-cache', dir, 'validate', 'county.car', '--output-csv', 'errors.csv'], { cwd: dir, encoding: 'utf8' });
    assert.ifError(result.error);
    const csv = readFileSync(join(dir, 'errors.csv'), 'utf8');
    assert.equal(result.status, error ? 1 : 0, result.stderr + csv);
    if (error) assert.match(csv, error);
  }
  // A packed v2 group links to a tar.gz containing document.txt with the text "parcel 12345".
  const archive = await block(Buffer.from('H4sIAAAAAAACE0vJTy7NTc0r0SupKGGgETAAAjMTEzANBOi0gYGhCYINEjc0MDY0Z1AwYKADKC0uSSwCWs8wMkFBYlFyao6CoZGxiSnDKBgFo2AUjIIRAwDz69fbAAgAAA==', 'base64'), raw);
  const source = { scope: 'individual', name: 'parcel', content_type: 'text/plain', content_encoding: 'tar.gz', content: archive.cid };
  const { cid: sourceCid } = await block(source);
  const group = await block({
    label: 'County',
    entities: { [request.cid]: http, [sourceCid]: source },
    relationships: { [key]: [{ from: String(request.cid), to: String(sourceCid) }] },
  });
  const shard = await block({ groups: [group.cid] });
  const index = await block({ label: 'DataGroupIndex', version: 2, count: 1, schema: manifest.County.ipfsCid, shards: [shard.cid] });
  writeFileSync(join(dir, 'county.car'), await car(index.cid, [index, shard, group, archive]));
  const v2 = spawnSync(process.env.ELEPHANT_CLI, ['--offline', '--schema-cache', dir, 'validate', 'county.car', '--output-csv', 'errors.csv'], { cwd: dir, encoding: 'utf8' });
  assert.ifError(v2.error);
  assert.equal(v2.status, 0, v2.stderr + readFileSync(join(dir, 'errors.csv'), 'utf8'));

  const linked = { [key]: [edge.cid] };
  await check(linked, linked);
  await check({}, linked, /missing required property 'source_http_request_has_source_document'/);
  await check(linked, {}, /missing required property 'source_http_request_has_source_document'/);
  // Even an existing block's exact CID as text cannot substitute for an IPLD link.
  await check({ [key]: [String(edge.cid)] }, linked, /must be an IPLD link/);
  const absent = await block({ from: request.cid, to: request.cid });
  await check(linked, { [key]: [absent.cid] }, /is not in the car/i);
});
