'use strict';

// Checks that PR_TITLE is a Conventional Commit title (see AGENTS.md) whose
// scopes are all listed in topics.cjs, and says where the release notes will
// list the PR. Run by .github/workflows/pr-title.yml.

const {'changelog-sections': SECTIONS} = require('../../release-please-config.json');
const {topicOf, unknownScopes} = require('./topics.cjs');

const GUIDE = 'docs/checklists/choosing-a-commit-scope.md';
const TYPES = 'feat|fix|docs|test|refactor|chore|perf|ci|build|revert';
// The release notes list these, under Other if they have no scope.
const NEEDS_SCOPE = ['feat', 'fix', 'perf'];
// Conventional Commits 1.0.0, including several scopes as in
// `fix(strategy,post-trade): ...`, plus GitHub's own `Revert "..."`.
const TITLE = new RegExp(`^(${TYPES})(?:\\(([A-Za-z0-9][A-Za-z0-9_./,-]*)\\))?(!)?: \\S.*$`);
const GITHUB_REVERT = /^Revert "[^\r\n]+"(?:\s*\(#\d+\))?$/;

// What is wrong with the title, or null if it is valid.
function titleError(title) {
  if (/[\r\n]/.test(title)) {
    return 'The PR title contains a newline.';
  }
  if (GITHUB_REVERT.test(title)) {
    return null;
  }
  const match = TITLE.exec(title);
  if (!match) {
    return [
      'PR titles must follow Conventional Commits (see AGENTS.md):',
      '  type(optional-scope): concise summary',
      '',
      `Allowed types: ${TYPES.replaceAll('|', ', ')}`,
      'Examples:',
      '  feat(signals): add book imbalance decay',
      '  fix(strategy,post-trade): harden empty-book record invariants',
      '  refactor!: drop deprecated venue config key',
    ].join('\n');
  }
  const [, type, scope] = match;
  if (scope === undefined) {
    return NEEDS_SCOPE.includes(type)
      ? `A ${type} title needs a scope, which picks its topic in the release notes.\n\nChoose one from ${GUIDE}.`
      : null;
  }
  const unknown = unknownScopes(scope);
  if (unknown.length) {
    return [
      `Unknown scope: ${unknown.map(name => JSON.stringify(name)).join(', ')}`,
      '',
      `Choose a scope from ${GUIDE}.`,
      'To add one, follow "Add a scope" in that guide, in this PR.',
    ].join('\n');
  }
  return null;
}

// Where the release notes list a valid title, or null if they leave it out.
// They list a breaking change whatever its type.
function releaseNotesPlace(title) {
  const match = TITLE.exec(title);
  if (!match) {
    return null; // GitHub's own `Revert "..."`.
  }
  const [, type, scope, breaking] = match;
  const {section, hidden} = SECTIONS.find(entry => entry.type === type);
  return hidden && !breaking ? null : {topic: topicOf({scope}), section};
}

if (require.main === module) {
  const title = process.env.PR_TITLE || '';
  const error = titleError(title);
  if (error) {
    console.error(`${error}\n\nReceived: ${JSON.stringify(title)}`);
    process.exitCode = 1;
  } else {
    console.log(`Valid PR title: ${title}`);
    const place = releaseNotesPlace(title);
    // GitHub shows a `::notice` on the check's summary page.
    console.log(
      place
        ? `::notice title=Release notes::Listed under ${place.topic} → ${place.section}. If that topic is wrong, change the first scope: see ${GUIDE}.`
        : '::notice title=Release notes::Not listed, because of its type.',
    );
  }
}

module.exports = {releaseNotesPlace, titleError};
