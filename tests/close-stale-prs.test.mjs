import assert from 'node:assert/strict';
import { test } from 'node:test';
import { closeStalePulls, selectStalePulls } from '../scripts/close-stale-prs.mjs';

const NOW = Date.parse('2026-12-24T18:00:00Z');

test('selects open PRs older than 3 days and skips recent or keep-open PRs', () => {
  const pulls = [
    { number: 1, title: 'old', state: 'open', created_at: '2026-12-21T17:59:59Z', labels: [] },
    { number: 2, title: 'recent', state: 'open', created_at: '2026-12-21T18:00:01Z', labels: [] },
    { number: 3, title: 'exempt', state: 'open', created_at: '2026-12-01T00:00:00Z', labels: [{ name: 'keep-open' }] },
    { number: 4, title: 'exempt-case', state: 'open', created_at: '2026-12-01T00:00:00Z', labels: [{ name: 'Keep-Open' }] },
  ];
  const stale = selectStalePulls(pulls, { now: NOW, maxDays: 3 });
  assert.deepEqual(stale.map((s) => s.pr.number), [1]);
});

test('closeStalePulls comments and closes only stale PRs, respecting dryRun', () => {
  const pulls = [
    { number: 10, title: 'stale pr', state: 'open', created_at: '2026-12-20T00:00:00Z', labels: [] },
    { number: 11, title: 'fresh pr', state: 'open', created_at: '2026-12-24T00:00:00Z', labels: [] },
  ];
  const comments = [];
  const closed = [];
  const api = {
    listOpenPulls: () => pulls,
    createComment: (number, body) => comments.push({ number, body }),
    closePull: (number) => closed.push(number),
  };

  const dry = closeStalePulls(api, { now: NOW, maxDays: 3, dryRun: true });
  assert.equal(dry.closed.length, 1);
  assert.equal(comments.length, 0);
  assert.equal(closed.length, 0);

  const live = closeStalePulls(api, { now: NOW, maxDays: 3, dryRun: false });
  assert.equal(live.closed.length, 1);
  assert.deepEqual(closed, [10]);
  assert.equal(comments.length, 1);
  assert.match(comments[0].body, /over 3 days/);
});
