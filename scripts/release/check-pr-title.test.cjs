'use strict';

const assert = require('node:assert/strict');
const {spawnSync} = require('node:child_process');
const path = require('node:path');
const test = require('node:test');
const {parseConventionalCommits} = require('release-please/build/src/commit');
const config = require('../../release-please-config.json');
const {ByTopicChangelogNotes} = require('./changelog-notes.cjs');
const {releaseNotesPlace, titleError} = require('./check-pr-title.cjs');

test('accepts Conventional Commit titles with listed scopes', () => {
  for (const title of [
    'fix(segments): upload a segment replaced during its own upload',
    'feat(okx): a venue scope comes from its docs page',
    'fix(strategy,post_trade): several scopes, one in an older spelling',
    'feat(univ3)!: a breaking change',
    'refactor!: no scope',
    'test: no scope',
    'chore(main): release 0.2.0',
    'Revert "feat(oss): any title (#12)"',
    'Revert "feat(oss): any title" (#13)',
  ]) {
    assert.equal(titleError(title), null, title);
  }
});

test('rejects a scope that is not listed, wherever it comes', () => {
  assert.match(titleError('fix(sync): x'), /^Unknown scope: "sync"\n/);
  assert.match(titleError('fix(signals,sync,oss): x'), /^Unknown scope: "sync", "oss"\n/);
  assert.match(titleError('fix(signals,): x'), /^Unknown scope: ""\n/);
  assert.match(titleError('fix(research): x'), /^Unknown scope: "research"\n/);
  assert.match(titleError('fix(README): x'), /^Unknown scope: "readme"\n/);
});

test('requires a scope on the types the release notes list', () => {
  for (const type of ['feat', 'fix', 'perf']) {
    assert.match(titleError(`${type}: x`), /needs a scope/, type);
    assert.match(titleError(`${type}!: x`), /needs a scope/, type);
  }
});

test('says where the release notes list a title, as they do', async () => {
  const places = {
    'feat(okx): x': {topic: 'Venues', section: 'Features'},
    'fix(markouts): x': {topic: 'Strategy & Runtime', section: 'Bug Fixes'},
    'perf(replay,okx): x': {topic: 'Simulator', section: 'Performance'},
    'revert(signals): x': {topic: 'Signals', section: 'Reverts'},
    'feat(live-viewer)!: x': {topic: 'Tools', section: 'Features'},
    'refactor(signals)!: x': {topic: 'Signals', section: 'Refactoring'},
    'docs(okx): x': null,
    'test: x': null,
    'Revert "feat(okx): x"': null,
  };
  for (const [title, place] of Object.entries(places)) {
    assert.deepEqual(releaseNotesPlace(title), place, title);
    const commits = parseConventionalCommits([{sha: 'a'.repeat(40), message: title, files: []}]);
    const notes = commits.length
      ? await new ByTopicChangelogNotes().buildNotes(commits, {
          owner: 'o',
          repository: 'r',
          version: '1.0.0',
          previousTag: 'v0.9.0',
          currentTag: 'v1.0.0',
          targetBranch: 'main',
          changelogSections: config['changelog-sections'],
        })
      : '';
    const headings = [...notes.matchAll(/^###+ (?!⚠)(.*)$/gm)].map(match => match[1]);
    assert.deepEqual(headings, place ? [place.topic, place.section] : [], title);
  }
});

test('rejects titles that are not Conventional Commits', () => {
  for (const title of [
    '',
    'Fix the upload',
    'feature(signals): x',
    'fix(signals):x',
    'fix(signals): ',
    'fix(): x',
    'fix(signals, venues): x',
  ]) {
    assert.match(titleError(title), /must follow Conventional Commits/, title);
  }
  assert.match(titleError('fix: x\ny'), /newline/);
});

test('the command reads PR_TITLE and fails on a bad one', () => {
  const run = title =>
    spawnSync(process.execPath, [path.join(__dirname, 'check-pr-title.cjs')], {
      env: {...process.env, PR_TITLE: title},
      encoding: 'utf8',
    });
  const passed = run('fix(segments): x');
  assert.equal(passed.status, 0);
  assert.match(passed.stdout, /^::notice title=Release notes::Listed under Venues → Bug Fixes\./m);
  const failed = run('fix(sync): x');
  assert.equal(failed.status, 1);
  assert.match(failed.stderr, /choosing-a-commit-scope\.md[^]*Received: "fix\(sync\): x"/);
});
