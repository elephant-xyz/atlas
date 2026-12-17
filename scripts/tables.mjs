import * as dagJson from '@ipld/dag-json';
import * as dagPb from '@ipld/dag-pb';
import { CID } from 'multiformats/cid';
import * as raw from 'multiformats/codecs/raw';

export function isRawTables(cid) {
  const { code } = CID.parse(cid);
  if (code === dagJson.code) return false;
  if (code === raw.code) return true;
  throw new Error(`unsupported tables codec 0x${code.toString(16)}`);
}

/** Both codecs carry the same JSON. Only a DAG-JSON pin follows its links. */
export function tableParts(node, tables, countyRoot) {
  const independent = isRawTables(tables);
  if (node?.label !== 'CountyTables') throw new Error(`label is ${JSON.stringify(node?.label)}, expected CountyTables`);
  const county = independent ? CID.asCID(node.county_root) : node.county_root;
  if (county?.toString() !== countyRoot) throw new Error(`county_root is ${node.county_root}, expected ${countyRoot}`);
  const names = Object.keys(node.tables ?? {}).sort();
  if (!names.length) throw new Error('missing non-empty `tables`');
  const parts = [];
  const seen = new Set();
  for (const name of names) {
    const table = node.tables[name];
    if (independent && (!Array.isArray(table?.parts) || (!table.parts.length && table.rows !== 0))) throw new Error(`${name} needs parts for its rows`);
    for (const [i, part] of (table.parts ?? []).entries()) {
      const path = `${name}/parts/${i}`;
      const cid = part.cid?.toString();
      if (independent) {
        const link = CID.asCID(part.cid);
        if (!link || (link.code !== raw.code && link.code !== dagPb.code)) throw new Error(`${path} needs a Parquet part CID link (raw or dag-pb)`);
        if (seen.has(cid)) continue;
        seen.add(cid);
      }
      parts.push({ path, cid });
    }
  }
  return parts;
}
