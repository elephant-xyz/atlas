import assert from 'node:assert/strict';
import { test } from 'node:test';
import { CHECK_NAME, evaluatePull, indexManifest, reportPull } from '../scripts/schema-freshness.mjs';

const MANIFEST = {
  County: { ipfsCid: 'bafkrei-county-live', type: 'dataGroup' },
  HOA_: { ipfsCid: 'bafkrei-hoa-live', type: 'dataGroup' },
  Mortgage: { ipfsCid: 'bafkrei-mortgage-live', type: 'dataGroup' },
  Tax: { ipfsCid: 'bafkrei-tax-live', type: 'dataGroup' },
  Seed: { ipfsCid: 'bafkrei-seed-live', type: 'dataGroup' },
  parcel: { ipfsCid: 'bafkrei-parcel-class', type: 'class' },
};

function makeFixture({
  files = [{ filename: 'counties/FL/lee.json', status: 'modified' }],
  basePage = {
    groups: {
      county: { cid: 'cid-c-old', schema: 'bafkrei-county-ancient', tables: 't-c-old' },
      mortgage: { cid: 'cid-m-old', schema: 'bafkrei-mortgage-old', tables: 't-m-old' },
    },
  },
  headPage = {
    groups: {
      county: { cid: 'cid-c-old', schema: 'bafkrei-county-ancient', tables: 't-c-old' },
      mortgage: { cid: 'cid-m-new', schema: 'bafkrei-mortgage-live', tables: 't-m-new' },
    },
  },
  checkRuns = [],
  comments = [],
} = {}) {
  const createdChecks = [];
  const createdComments = [];
  const pr = {
    number: 42,
    state: 'open',
    base: { ref: 'main', sha: 'base-sha' },
    head: { ref: 'mining-node/mortgage-fl-lee', sha: 'head-sha' },
  };
  const api = {
    listPullFiles: () => files,
    getMergeBaseSha: () => 'merge-base-sha',
    readJsonAtRef: (_path, ref) => (ref === 'head-sha' ? headPage : basePage),
    listCheckRuns: () => checkRuns,
    createCheckRun: (payload) => createdChecks.push(payload),
    listComments: () => comments,
    createComment: (_num, body) => createdComments.push(body),
  };
  return { pr, api, createdChecks, createdComments, latest: indexManifest(MANIFEST) };
}

test('passes when changed group matches live schema (ignoring untouched legacy sibling groups)', () => {
  const { pr, api, latest } = makeFixture();
  const res = evaluatePull(pr, latest, api);
  assert.equal(res.ok, true);
  assert.equal(res.checked, 1);
  assert.deepEqual(res.mismatches, []);
});

test('passes for PRs that do not modify county files', () => {
  const { pr, api, latest } = makeFixture({
    files: [{ filename: '.github/workflows/validate.yml', status: 'modified' }],
  });
  const res = evaluatePull(pr, latest, api);
  assert.equal(res.ok, true);
  assert.equal(res.checked, 0);
});

test('fails when changed group uses an outdated schema CID', () => {
  const { pr, api, latest } = makeFixture({
    headPage: {
      groups: {
        county: { cid: 'cid-c-old', schema: 'bafkrei-county-ancient', tables: 't-c-old' },
        mortgage: { cid: 'cid-m-new', schema: 'bafkrei-mortgage-outdated', tables: 't-m-new' },
      },
    },
  });
  const res = evaluatePull(pr, latest, api);
  assert.equal(res.ok, false);
  assert.equal(res.mismatches.length, 1);
  assert.equal(res.mismatches[0].key, 'mortgage');
  assert.equal(res.mismatches[0].expectedSchema, 'bafkrei-mortgage-live');
});

test('normalizes HOA_ manifest key against hoa group key', () => {
  const { pr, api, latest } = makeFixture({
    files: [{ filename: 'counties/FL/lee.json', status: 'added' }],
    basePage: null,
    headPage: {
      groups: {
        hoa: { cid: 'cid-h', schema: 'bafkrei-hoa-live', tables: 't-h' },
      },
    },
  });
  const res = evaluatePull(pr, latest, api);
  assert.equal(res.ok, true);
  assert.equal(res.checked, 1);
});

test('exempts rollback/backfill entries already published in index.json', () => {
  const { pr, api, latest } = makeFixture({
    headPage: {
      groups: {
        mortgage: { cid: 'cid-m-rollback', schema: 'bafkrei-mortgage-outdated', tables: 't-m-old' },
      },
    },
  });
  const publishedIndex = {
    counties: [
      {
        state: 'FL',
        county: 'lee',
        groups: { mortgage: { cid: 'cid-m-rollback', schema: 'bafkrei-mortgage-outdated' } },
      },
    ],
  };
  const res = evaluatePull(pr, latest, api, publishedIndex);
  assert.equal(res.ok, true);
});

test('reportPull publishes failing check run and posts one deduplicated comment when validate previously succeeded', () => {
  const { pr, api, latest, createdChecks, createdComments } = makeFixture({
    headPage: {
      groups: {
        mortgage: { cid: 'cid-m-new', schema: 'bafkrei-mortgage-outdated', tables: 't-m-new' },
      },
    },
    checkRuns: [{ name: 'validate', conclusion: 'success' }],
  });
  const first = reportPull(pr, latest, api);
  assert.equal(first.ok, false);
  assert.equal(first.commented, true);
  assert.equal(createdChecks.length, 1);
  assert.equal(createdChecks[0].name, CHECK_NAME);
  assert.equal(createdChecks[0].conclusion, 'failure');
  assert.equal(createdComments.length, 1);

  // Second run sees the marker comment and does not post a duplicate.
  const second = reportPull(pr, latest, {
    ...api,
    listComments: () => createdComments.map((body) => ({ body })),
  });
  assert.equal(second.commented, false);
  assert.equal(createdComments.length, 1);
});

test('reportPull with postCheckRun=false performs read-only check without write API calls', () => {
  const { pr, api, latest, createdChecks, createdComments } = makeFixture({
    headPage: {
      groups: {
        mortgage: { cid: 'cid-m-new', schema: 'bafkrei-mortgage-outdated', tables: 't-m-new' },
      },
    },
    checkRuns: [{ name: 'validate', conclusion: 'success' }],
  });
  const res = reportPull(pr, latest, api, { postCheckRun: false });
  assert.equal(res.ok, false);
  assert.equal(res.commented, false);
  assert.equal(createdChecks.length, 0);
  assert.equal(createdComments.length, 0);
});
