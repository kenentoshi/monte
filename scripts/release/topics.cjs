'use strict';

// The scopes a commit or PR title can use, by the topic (heading) they appear
// under in the release notes. The release notes (changelog-notes.cjs) and the
// PR title check (check-pr-title.cjs) both read this file. It needs no npm
// packages, so the title check can run without installing any.
//
// A venue's scope is the name of its page in docs/venues, so a new venue needs
// no change here. See docs/checklists/choosing-a-commit-scope.md.

const fs = require('node:fs');
const path = require('node:path');

const VENUE_DOCS = path.join(__dirname, '../../docs/venues');
const OTHER = 'Other';

// In the order the release notes list them, with `-` for `_` in scopes.
const SCOPES_BY_TOPIC = {
  'Strategy & Runtime': `strategy runtime execution actors quoter live post-trade markouts
    valuation risk-monitor nats locks config core`,
  Signals: `signals signal engine expression signal-sampling sampling fitting
    fit-signals`,
  Simulator: 'simulator simulation sim replay feed-replay candles',
  Venues: `venues market-data market-data-quality segments recorder finalizer backfill market-data-backfill feed
    historical-data funding stats market-stats evm onchain clmm contracts
    afperps`,
  Tools: `tools live-viewer signal-viewer market-data-viewer viewer
    data-dashboard dashboard deployment deploy research-host docker build-info examples demo
    onboarding python scripts profiling`,
  // `main` is the scope release-please gives its Release PRs.
  [OTHER]: 'release agents changelog docs ci deps tests main',
};
const TOPICS = Object.keys(SCOPES_BY_TOPIC);

function venueScopes() {
  return ['order-entry', 'market-data'].flatMap(dir =>
    fs
      .readdirSync(path.join(VENUE_DOCS, dir))
      .filter(file => file.endsWith('.md') && file !== 'README.md')
      .map(file => path.basename(file, '.md')),
  );
}

const topicByScope = new Map(venueScopes().map(scope => [scope, 'Venues']));
for (const [topic, scopes] of Object.entries(SCOPES_BY_TOPIC)) {
  for (const scope of scopes.split(/\s+/)) {
    topicByScope.set(scope, topic);
  }
}

// `a,b_c` as its scopes, spelled as they are above.
const splitScopes = scope =>
  (scope || '').split(',').map(name => name.trim().toLowerCase().replace(/_/g, '-'));

// The topic of a commit, from its first scope.
const topicOf = commit => topicByScope.get(splitScopes(commit.scope)[0]) || OTHER;

// The scopes in `a,b` that are not listed above.
const unknownScopes = scope => splitScopes(scope).filter(name => !topicByScope.has(name));

module.exports = {TOPICS, topicOf, unknownScopes};
