import assert from 'node:assert/strict';
import { test } from 'node:test';
import { candidate } from '../scripts/auto-merge.mjs';

function fixture() {
  const user = { login: 'trusted', id: 1 };
  const repo = { id: 2, owner: user };
  const pr = { number: 9, user, state: 'open', draft: false, base: { ref: 'main' },
    head: { sha: 'abc', ref: 'county/fl', repo }, changed_files: 1 };
  const run = { id: 3, path: '.github/workflows/validate.yml', event: 'pull_request', conclusion: 'success',
    head_sha: 'abc', head_branch: 'county/fl', head_repository: repo, actor: user, pull_requests: [] };
  const event = { workflow_run: run };
  const latest = structuredClone(run);
  const pages = [[{ filename: 'counties/FL/lee.json' }]];
  const current = structuredClone(pr);
  let reads = 0;
  function get(path, ...flags) {
    if (path === 'pulls?state=open&base=main&head=trusted%3Acounty%2Ffl') return [pr];
    if (path === 'pulls/9') return reads++ ? current : pr;
    if (path === 'actions/workflows/validate.yml/runs?event=pull_request&head_sha=abc&per_page=1') {
      return { workflow_runs: [latest] };
    }
    assert.equal(path, 'pulls/9/files?per_page=100');
    assert.deepEqual(flags, ['--paginate', '--slurp']);
    return pages;
  }
  return { pr, run, latest, pages, current, check: (input = event) => candidate(input, { trusted: 1 }, get) };
}

test('matches the validated SHA even when the run has no linked PRs', () => {
  assert.deepEqual(fixture().check(), { number: 9, sha: 'abc' });
});

test('a ready draft needs successful validation of its current revision', () => {
  const { pr, latest, check } = fixture();
  const event = { action: 'ready_for_review', pull_request: pr };
  assert.deepEqual(check(event), { number: 9, sha: 'abc' });
  latest.conclusion = null;
  assert.equal(check(event), undefined);
});

for (const [reason, change] of Object.entries({
  'unlisted author': ({ pr }) => { pr.user = { login: 'other', id: 4 }; },
  'recycled login': ({ pr }) => { pr.user = { login: 'trusted', id: 4 }; },
  'untrusted push': ({ latest }) => { latest.actor = { login: 'other', id: 4 }; },
  draft: ({ pr }) => { pr.draft = true; },
  closed: ({ pr }) => { pr.state = 'closed'; },
  'other base': ({ pr }) => { pr.base.ref = 'dev'; },
  'other workflow': ({ run }) => { run.path = '.github/workflows/other.yml'; },
  'other event': ({ run }) => { run.event = 'push'; },
  'failed run': ({ run }) => { run.conclusion = 'failure'; },
  'newer failed run': ({ latest }) => { latest.conclusion = 'failure'; },
  'stale result': ({ pr }) => { pr.head.sha = 'def'; },
  'different fork': ({ latest }) => { latest.head_repository.id = 77; },
  'merge conflict': ({ current }) => { current.mergeable = false; },
  'push while listing files': ({ current }) => { current.head.sha = 'def'; },
  'renamed script': ({ pages }) => { pages[0][0].previous_filename = 'scripts/tool.mjs'; },
  'truncated listing': ({ pr }) => { pr.changed_files = 3001; },
  'mixed changes across pages': ({ pr, pages }) => {
    pages.push([{ filename: '.github/workflows/validate.yml' }]);
    pr.changed_files++;
  },
})) {
  test(`skip ${reason}`, () => {
    const data = fixture();
    change(data);
    assert.equal(data.check(), undefined);
  });
}
