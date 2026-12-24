#!/usr/bin/env node
// Checks open pull requests against the live Elephant lexicon schema manifest.
// - On `pull_request` (POST_CHECK_RUN=false, FAIL_ON_MISMATCH=true), runs read-only and exits
//   non-zero on outdated schemas so GitHub Actions reports the `lexicon-schema` job status
//   directly on the PR head SHA (works on public repos without pull_request_target).
// - On `schedule` / `workflow_dispatch` (POST_CHECK_RUN=true), publishes `lexicon-schema` check
//   runs on open PRs so a lexicon update immediately invalidates previously green PRs.
import { execFileSync } from 'node:child_process';
import { appendFileSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const CHECK_NAME = 'lexicon-schema';
export const DEFAULT_MANIFEST_URL = 'https://lexicon.elephant.xyz/api/manifest';

/** Normalize a data-group name or Atlas group key for case/punctuation-insensitive matching. */
export function normalizeGroupName(name) {
  return String(name ?? '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
}

/** Index dataGroup entries in a lexicon manifest by normalized group key and by CID. */
export function indexManifest(manifest) {
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) {
    throw new Error('Lexicon manifest must be a JSON object');
  }
  const byName = new Map();
  const byCid = new Map();
  for (const [name, entry] of Object.entries(manifest)) {
    if (entry?.type !== 'dataGroup' || typeof entry.ipfsCid !== 'string' || !entry.ipfsCid) continue;
    const key = normalizeGroupName(name);
    if (!key) continue;
    byName.set(key, { name, cid: entry.ipfsCid });
    const list = byCid.get(entry.ipfsCid) ?? [];
    list.push(name);
    byCid.set(entry.ipfsCid, list);
  }
  if (!byName.size) throw new Error('Lexicon manifest contains no dataGroup entries');
  return { byName, byCid };
}

/** Fetch the live lexicon manifest with bounded retries for transient errors. */
export async function fetchManifest(url = process.env.ELEPHANT_SCHEMA_MANIFEST_URL || DEFAULT_MANIFEST_URL, fetchFn = fetch) {
  let lastError;
  for (let attempt = 1; attempt <= 4; attempt++) {
    try {
      const res = await fetchFn(url, {
        headers: { accept: 'application/json', 'cache-control': 'no-cache' },
        signal: AbortSignal.timeout(30_000),
      });
      if (!res.ok) {
        const err = new Error(`lexicon manifest ${url}: HTTP ${res.status}`);
        if ((res.status === 429 || res.status >= 500) && attempt < 4) {
          lastError = err;
          await new Promise((r) => setTimeout(r, 1_000 * 2 ** (attempt - 1)));
          continue;
        }
        throw err;
      }
      const data = await res.json();
      indexManifest(data);
      return data;
    } catch (e) {
      lastError = e;
      if (attempt < 4) {
        await new Promise((r) => setTimeout(r, 1_000 * 2 ** (attempt - 1)));
        continue;
      }
    }
  }
  throw lastError;
}

function ghApi(repo, path, { method = 'GET', body, paginate = false } = {}) {
  const args = ['api'];
  if (method !== 'GET') args.push('--method', method);
  if (paginate) args.push('--paginate', '--slurp');
  args.push(`repos/${repo}/${path}`);
  const opts = { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 };
  if (body !== undefined) {
    args.push('--input', '-');
    opts.input = JSON.stringify(body);
  }
  const out = execFileSync('gh', args, opts);
  return out.trim() ? JSON.parse(out) : null;
}

export function createGitHubClient(repo) {
  return {
    listOpenPulls: () => ghApi(repo, 'pulls?state=open&per_page=100', { paginate: true }).flat(),
    getPull: (number) => ghApi(repo, `pulls/${number}`),
    listPullFiles: (number) => ghApi(repo, `pulls/${number}/files?per_page=100`, { paginate: true }).flat(),
    getMergeBaseSha: (base, head) => {
      try {
        const cmp = ghApi(repo, `compare/${encodeURIComponent(base)}...${encodeURIComponent(head)}`);
        return cmp?.merge_base_commit?.sha ?? null;
      } catch {
        return null;
      }
    },
    readJsonAtRef: (path, ref) => {
      try {
        const res = ghApi(repo, `contents/${path.split('/').map(encodeURIComponent).join('/')}?ref=${encodeURIComponent(ref)}`);
        if (!res?.content) return null;
        return JSON.parse(Buffer.from(res.content, 'base64').toString('utf8'));
      } catch {
        return null;
      }
    },
    listCheckRuns: (sha) => ghApi(repo, `commits/${sha}/check-runs?per_page=100`)?.check_runs ?? [],
    createCheckRun: (payload) => ghApi(repo, 'check-runs', { method: 'POST', body: payload }),
    listComments: (number) => ghApi(repo, `issues/${number}/comments?per_page=100`, { paginate: true }).flat(),
    createComment: (number, body) => ghApi(repo, `issues/${number}/comments`, { method: 'POST', body: { body } }),
  };
}

function sameGroup(a, b) {
  if (!a || !b) return false;
  return a.cid === b.cid && a.schema === b.schema && a.tables === b.tables && a.car === b.car;
}

/**
 * Evaluate all changed county groups in a PR against the indexed live lexicon manifest.
 * Groups whose `{cid, schema}` already appear in `publishedIndex` (rollback/backfill) are exempt.
 */
export function evaluatePull(pr, latest, api, publishedIndex = null) {
  const files = api.listPullFiles(pr.number);
  const countyFiles = files.filter(
    (f) => f.status !== 'removed' && f.filename.startsWith('counties/') && f.filename.endsWith('.json'),
  );
  if (!countyFiles.length) {
    return {
      ok: true,
      checked: 0,
      mismatches: [],
      title: 'No county data groups changed',
      summary: 'This pull request does not modify any county data group under `counties/`.',
    };
  }

  const baseSha = api.getMergeBaseSha(pr.base.ref, pr.head.sha) ?? pr.base.sha;
  const publishedMap = new Map();
  for (const c of publishedIndex?.counties ?? []) {
    publishedMap.set(`counties/${c.state}/${c.county}.json`, c.groups ?? {});
  }

  const mismatches = [];
  let checked = 0;

  for (const file of countyFiles) {
    const headPage = api.readJsonAtRef(file.filename, pr.head.sha);
    if (!headPage?.groups || typeof headPage.groups !== 'object') continue;
    const basePage = file.status === 'added' ? null : api.readJsonAtRef(file.filename, baseSha);
    const baseGroups = basePage?.groups ?? {};
    const publishedGroups = publishedMap.get(file.filename) ?? {};

    for (const [key, group] of Object.entries(headPage.groups)) {
      if (!group || typeof group !== 'object') continue;
      if (sameGroup(group, baseGroups[key])) continue;
      checked++;

      const pub = publishedGroups[key];
      if (pub && pub.cid === group.cid && pub.schema === group.schema) continue;

      const norm = normalizeGroupName(key);
      if (norm === 'seed') {
        mismatches.push({
          path: file.filename,
          key,
          prSchema: group.schema ?? '(missing)',
          expectedSchema: '(disallowed)',
          reason: 'Seed cannot be registered as a top-level group',
        });
        continue;
      }

      const expected = latest.byName.get(norm);
      if (!expected) {
        mismatches.push({
          path: file.filename,
          key,
          prSchema: group.schema ?? '(missing)',
          expectedSchema: '(unknown)',
          reason: `no matching dataGroup in live lexicon manifest for \`${key}\``,
        });
        continue;
      }

      if (group.schema !== expected.cid) {
        const other = latest.byCid.get(group.schema);
        const reason = other
          ? `belongs to \`${other.join('/')}\` instead of \`${expected.name}\``
          : `outdated schema for \`${expected.name}\``;
        mismatches.push({
          path: file.filename,
          key,
          prSchema: group.schema ?? '(missing)',
          expectedSchema: expected.cid,
          reason,
        });
      }
    }
  }

  if (!mismatches.length) {
    return {
      ok: true,
      checked,
      mismatches,
      title: `All ${checked} changed group(s) match the live lexicon schema`,
      summary: `Verified ${checked} changed county group(s) against the live lexicon manifest.`,
    };
  }

  const rows = mismatches
    .map((m) => `| \`${m.path}\` | \`${m.key}\` | \`${m.prSchema}\` | \`${m.expectedSchema}\` | ${m.reason} |`)
    .join('\n');
  const first = mismatches[0];
  return {
    ok: false,
    checked,
    mismatches,
    title: `Outdated schema for ${first.key} (${mismatches.length} mismatch${mismatches.length === 1 ? '' : 'es'})`,
    summary: [
      'One or more changed county groups do not match the latest Elephant lexicon schema manifest.',
      '',
      'Because CAR archives embed the schema CID inside their content-addressed IPLD blocks, the archive must be rebuilt and re-validated with the latest schema before this PR can merge.',
      '',
      '| File | Group | PR Schema CID | Live Lexicon Schema CID | Reason |',
      '| --- | --- | --- | --- | --- |',
      rows,
    ].join('\n'),
  };
}

/**
 * Evaluate a PR, publish the `lexicon-schema` check run on its head SHA, and post one deduplicated
 * comment if a previously green `validate` run is now stale due to a lexicon schema update.
 */
export function reportPull(pr, latest, api, { publishedIndex = null, dryRun = false, postCheckRun = true } = {}) {
  const result = evaluatePull(pr, latest, api, publishedIndex);
  const sha = pr.head.sha;

  if (!dryRun && postCheckRun) {
    api.createCheckRun({
      name: CHECK_NAME,
      head_sha: sha,
      status: 'completed',
      conclusion: result.ok ? 'success' : 'failure',
      output: {
        title: result.title.slice(0, 255),
        summary: result.summary,
      },
    });
  }

  let commented = false;
  if (!result.ok && postCheckRun) {
    const runs = api.listCheckRuns(sha);
    const validateSucceeded = runs.some((r) => r.name === 'validate' && r.conclusion === 'success');
    if (validateSucceeded) {
      const fingerprint = result.mismatches.map((m) => `${m.key}:${m.expectedSchema}`).sort().join(',');
      const marker = `<!-- atlas-schema-freshness:${sha}:${fingerprint} -->`;
      const existing = api.listComments(pr.number);
      if (!existing.some((c) => typeof c.body === 'string' && c.body.includes(marker))) {
        const body = [
          marker,
          '### Lexicon schema updated since validation passed',
          '',
          result.summary,
        ].join('\n');
        if (!dryRun) api.createComment(pr.number, body);
        commented = true;
      }
    }
  }

  return { number: pr.number, sha, ...result, commented };
}

async function main() {
  const repo = process.env.GITHUB_REPOSITORY;
  if (!repo) throw new Error('GITHUB_REPOSITORY is required');
  const dryRun = process.env.DRY_RUN === 'true';
  const postCheckRun = process.env.POST_CHECK_RUN !== 'false';
  const manifest = await fetchManifest();
  const latest = indexManifest(manifest);
  const api = createGitHubClient(repo);
  const publishedIndex = api.readJsonAtRef('index.json', 'main');

  let pulls = [];
  const prArg = process.env.PR_NUMBER?.trim();
  if (prArg) {
    const pr = api.getPull(Number(prArg));
    if (pr?.state === 'open' && pr.base?.ref === 'main') pulls = [pr];
  } else if (
    (process.env.GITHUB_EVENT_NAME === 'pull_request' || process.env.GITHUB_EVENT_NAME === 'pull_request_target') &&
    process.env.GITHUB_EVENT_PATH
  ) {
    const event = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, 'utf8'));
    if (event.pull_request?.state === 'open' && event.pull_request.base?.ref === 'main') {
      pulls = [event.pull_request];
    }
  } else {
    pulls = api.listOpenPulls().filter((p) => p.base?.ref === 'main');
  }

  let failed = 0;
  for (const pr of pulls) {
    try {
      const r = reportPull(pr, latest, api, { publishedIndex, dryRun, postCheckRun });
      console.log(`#${r.number} (${r.sha.slice(0, 10)}): ${r.ok ? 'PASS' : 'FAIL'} - ${r.title}${r.commented ? ' [commented]' : ''}`);
      if (!r.ok && !postCheckRun) {
        console.error(r.summary);
      }
      if (process.env.GITHUB_STEP_SUMMARY && !postCheckRun) {
        appendFileSync(process.env.GITHUB_STEP_SUMMARY, `### PR #${r.number}: ${r.title}\n\n${r.summary}\n\n`);
      }
      if (!r.ok) failed++;
    } catch (e) {
      console.error(`#${pr.number}: ERROR - ${e.message}`);
      if (!postCheckRun) failed++;
    }
  }
  console.log(`Checked ${pulls.length} open PR(s); ${failed} outdated.`);
  if (process.env.FAIL_ON_MISMATCH === 'true' && failed > 0) {
    process.exit(1);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  await main();
}
