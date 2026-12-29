// A data group published as several archives ("packages"), such as one per recording year.
// The page's `cid` is then a raw block listing them, written by elephant-cli export-tables:
//   {"count":3,"label":"DataGroupPackages","packages":{"2025":{"cid":{"/":"bagu..."},"count":2},
//    "2026":{"cid":{"/":"bagu..."},"count":1}},"schema":"bafk...","version":1}
// A raw block has no IPFS links, so its pin holds nothing but itself: a new package is the only
// one uploaded, and every package needs a recursive pin of its own.
import * as dagJson from '@ipld/dag-json';
import { CID } from 'multiformats/cid';
import * as raw from 'multiformats/codecs/raw';

export const isPackageList = (cid) => CID.parse(cid).code === raw.code;

const isCount = (n) => Number.isSafeInteger(n) && n > 0;

/** The packages of a decoded list as [{ name, cid, count }], by name. `schema` is the page's. */
export function packagesOf(node, schema) {
  if (node?.label !== 'DataGroupPackages' || node.version !== 1) throw new Error('expected a DataGroupPackages version 1 list');
  if (Object.keys(node).sort().join() !== 'count,label,packages,schema,version') throw new Error('expected only count, label, packages, schema and version');
  if (node.schema !== schema) throw new Error(`schema ${node.schema} disagrees with page schema ${schema}`);
  const names = Object.keys(node.packages ?? {}).sort();
  if (!names.length) throw new Error('missing non-empty `packages`');
  const seen = new Set();
  const packages = names.map((name) => {
    const { cid: link, count, ...rest } = node.packages[name] ?? {};
    const cid = CID.asCID(link);
    if (!/^[a-z0-9_-]+$/.test(name)) throw new Error(`package name ${JSON.stringify(name)} may hold only a-z, 0-9, - and _`);
    if (cid?.code !== dagJson.code || !isCount(count) || Object.keys(rest).length) throw new Error(`package ${name} needs only a DAG-JSON archive link and a count`);
    if (seen.has(String(cid))) throw new Error(`package ${name} repeats archive ${cid}`);
    seen.add(String(cid));
    return { name, cid: String(cid), count };
  });
  const total = packages.reduce((sum, p) => sum + p.count, 0);
  if (node.count !== total) throw new Error(`count ${node.count} disagrees with the ${total} records of its packages`);
  return packages;
}
