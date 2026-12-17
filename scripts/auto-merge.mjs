import { execFileSync } from 'node:child_process';
import { appendFileSync, readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

function api(path, ...options) {
  return JSON.parse(execFileSync('gh', ['api', `repos/${process.env.GITHUB_REPOSITORY}/${path}`, ...options],
    { encoding: 'utf8', maxBuffer: 32 * 1024 * 1024 }));
}

export function candidate(event, authors, get = api) {
  // Check both login and immutable account ID so a recycled name never inherits access.
  const trusted = user => Number.isSafeInteger(user?.id) && authors[user.login] === user.id;
  const run = event.workflow_run;
  let number = event.pull_request?.number;
  if (run) {
    if (!trusted(run.actor) || !run.head_repository || run.path !== '.github/workflows/validate.yml' ||
        run.event !== 'pull_request' || run.conclusion !== 'success') return;
    // workflow_run.pull_requests can be empty for forks. Look up the exact source branch.
    const head = encodeURIComponent(`${run.head_repository.owner.login}:${run.head_branch}`);
    const matches = get(`pulls?state=open&base=main&head=${head}`).filter(pr =>
      pr.head.repo?.id === run.head_repository.id && pr.head.sha === run.head_sha);
    if (matches.length !== 1) return;
    number = matches[0].number;
  } else if (event.action !== 'ready_for_review') return;

  const pr = get(`pulls/${number}`);
  if (pr.state !== 'open' || pr.draft || pr.base.ref !== 'main' || !trusted(pr.user) || !pr.head.repo) return;
  const sha = pr.head.sha;
  if (sha !== (run?.head_sha ?? event.pull_request.head.sha)) return;

  // Recheck the latest run, including when a validated draft is marked ready.
  const { workflow_runs: [latest] } = get(`actions/workflows/validate.yml/runs?event=pull_request&head_sha=${sha}&per_page=1`);
  if (!latest || latest.conclusion !== 'success' || latest.head_sha !== sha ||
      latest.head_repository?.id !== pr.head.repo.id || latest.head_branch !== pr.head.ref ||
      !trusted(latest.actor) || (run && latest.id !== run.id)) return;

  const files = get(`pulls/${number}/files?per_page=100`, '--paginate', '--slurp').flat();
  // GitHub caps file listings at 3,000. Reject incomplete lists and renames across the boundary.
  if (!files.length || files.length !== pr.changed_files || files.some(file =>
    !file.filename.startsWith('counties/') ||
    (file.previous_filename && !file.previous_filename.startsWith('counties/')))) return;

  // The files API follows the branch. Check it again, then pin the merge request to this SHA.
  const current = get(`pulls/${number}`);
  if (current.head.sha === sha && current.state === 'open' && !current.draft &&
      current.base.ref === 'main' && current.mergeable !== false) {
    return { number, sha };
  }
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const event = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, 'utf8'));
  const result = candidate(event, JSON.parse(process.env.AUTO_MERGE_AUTHORS));
  if (result) appendFileSync(process.env.GITHUB_OUTPUT, `number=${result.number}\nsha=${result.sha}\n`);
  else console.log('No eligible county publication for this event.');
}
