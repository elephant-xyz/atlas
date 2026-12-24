#!/usr/bin/env node
// Automatically closes open pull requests that have not been merged within STALE_PR_DAYS (default: 3).
// Pull requests carrying the `keep-open` label are exempted.
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const DEFAULT_MAX_DAYS = 3;
export const EXEMPT_LABEL = 'keep-open';
const DAY_MS = 24 * 60 * 60 * 1000;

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
    createComment: (number, body) => ghApi(repo, `issues/${number}/comments`, { method: 'POST', body: { body } }),
    closePull: (number) => ghApi(repo, `pulls/${number}`, { method: 'PATCH', body: { state: 'closed' } }),
  };
}

/** Return PRs open for at least `maxDays` days (since creation) without an exempt label. */
export function selectStalePulls(pulls, { now = Date.now(), maxDays = DEFAULT_MAX_DAYS, exemptLabel = EXEMPT_LABEL } = {}) {
  const cutoffMs = maxDays * DAY_MS;
  const exempt = exemptLabel.toLowerCase();
  const stale = [];
  for (const pr of pulls) {
    if (pr.state && pr.state !== 'open') continue;
    const labels = (pr.labels ?? []).map((l) => String(l?.name ?? '').toLowerCase());
    if (labels.includes(exempt)) continue;
    const createdAt = Date.parse(pr.created_at);
    if (!Number.isFinite(createdAt)) continue;
    const ageMs = now - createdAt;
    if (ageMs >= cutoffMs) {
      stale.push({ pr, ageDays: ageMs / DAY_MS });
    }
  }
  return stale;
}

export function closeStalePulls(api, { now = Date.now(), maxDays = DEFAULT_MAX_DAYS, dryRun = false, exemptLabel = EXEMPT_LABEL } = {}) {
  const openPulls = api.listOpenPulls();
  const stale = selectStalePulls(openPulls, { now, maxDays, exemptLabel });
  const closed = [];
  for (const { pr, ageDays } of stale) {
    const body = `Closing automatically because this pull request has remained open for over ${maxDays} days (${ageDays.toFixed(1)} days) without merging. Reopen or open a fresh PR with the current lexicon schema when ready (add the \`${exemptLabel}\` label to opt out).`;
    if (!dryRun) {
      api.createComment(pr.number, body);
      api.closePull(pr.number);
    }
    closed.push({ number: pr.number, title: pr.title, ageDays });
  }
  return { totalOpen: openPulls.length, closed };
}

function main() {
  const repo = process.env.GITHUB_REPOSITORY;
  if (!repo) throw new Error('GITHUB_REPOSITORY is required');
  const parsedDays = Number(process.env.STALE_PR_DAYS || DEFAULT_MAX_DAYS);
  if (!Number.isFinite(parsedDays) || parsedDays <= 0) {
    throw new Error(`Invalid STALE_PR_DAYS: ${process.env.STALE_PR_DAYS}`);
  }
  const dryRun = process.env.DRY_RUN === 'true';
  const api = createGitHubClient(repo);
  const { totalOpen, closed } = closeStalePulls(api, { maxDays: parsedDays, dryRun });
  for (const c of closed) {
    console.log(`${dryRun ? '[DRY RUN] would close' : 'Closed'} #${c.number} (${c.ageDays.toFixed(1)}d): ${c.title}`);
  }
  console.log(`Scanned ${totalOpen} open PR(s); ${dryRun ? 'would close' : 'closed'} ${closed.length}.`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main();
}
