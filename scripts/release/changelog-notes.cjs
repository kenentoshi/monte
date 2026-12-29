'use strict';

// monte's by-topic release notes for release-please: one entry per commit on
// main, under a heading for its topic, then Features, Bug Fixes and so on.
//
// The topic comes from the first scope in the commit title; see topics.cjs.
//
// One entry per commit: a squash commit's title is the PR title and its body is the branch's commit
// messages. release-please also reads a body line such as `feat(x): ...` as a
// change, so without this most single-commit PRs are listed twice.

const {registerChangelogNotes} = require('release-please');
const {DefaultChangelogNotes} = require('release-please/build/src/changelog-notes/default');
const {TOPICS, topicOf} = require('./topics.cjs');

// The entry parsed from the commit's title, which GitHub ends with the PR
// number. release-please does not always put it first.
function titleEntry(entries) {
  const pr = entries[0].pullRequest?.number;
  return (
    entries.find(entry => pr && entry.bareMessage.endsWith(`(#${pr})`)) ||
    entries.find(entry => /\(#\d+\)$/.test(entry.bareMessage)) ||
    entries[0]
  );
}

function onePerCommit(commits) {
  const bySha = new Map();
  for (const commit of commits) {
    bySha.set(commit.sha, [...(bySha.get(commit.sha) || []), commit]);
  }
  return [...bySha.values()].map(entries => {
    // A BREAKING CHANGE footer can be parsed into a dropped entry, so keep
    // every distinct note.
    const notes = new Map();
    for (const note of entries.flatMap(entry => entry.notes)) {
      notes.set(`${note.title}\n${note.text}`, note);
    }
    return {...titleEntry(entries), notes: [...notes.values()]};
  });
}

const isBreaking = block => block.startsWith('### ⚠');

class ByTopicChangelogNotes extends DefaultChangelogNotes {
  // The default notes, split into the version heading and its `###` blocks.
  async defaultBlocks(commits, options) {
    // The default writer renames the notes it is given, so pass copies.
    const copies = commits.map(commit => ({
      ...commit,
      notes: commit.notes.map(note => ({...note})),
    }));
    const [heading, ...blocks] = (await super.buildNotes(copies, options)).split(/\n+(?=### )/);
    return {heading, blocks};
  }

  async buildNotes(commits, options) {
    const entries = onePerCommit(commits);
    const {heading, blocks} = await this.defaultBlocks(entries, options);
    // Breaking changes stay in one list above the topics. With no blocks, this
    // returns the heading alone, which release-please reads as nothing to release.
    const parts = [heading, ...blocks.filter(isBreaking)];
    for (const topic of TOPICS) {
      const inTopic = entries.filter(entry => topicOf(entry) === topic);
      const topicBlocks = (await this.defaultBlocks(inTopic, options)).blocks
        .filter(block => !isBreaking(block))
        .map(block => `#${block}`);
      if (topicBlocks.length) {
        parts.push(`### ${topic}`, ...topicBlocks);
      }
    }
    return parts.join('\n\n');
  }
}

// Replaces the default notes rather than adding a named type. release-please
// reads its config from the tip of main, but a release waiting for approval runs
// the scripts from its own commit, which would fail on a name added since.
function registerByTopic() {
  registerChangelogNotes('default', options => new ByTopicChangelogNotes(options));
}

module.exports = {ByTopicChangelogNotes, onePerCommit, registerByTopic};
