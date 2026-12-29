import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const source = readFileSync(new URL('../src/ui/strategy_filters.js', import.meta.url), 'utf8');
function filters(search = '') {
  const window = {location: {search, href: `http://localhost/viewer${search}`}, history: {replaceState(_, __, url) {window.location.href = String(url); window.location.search = url.search;}}};
  vm.runInNewContext(source, {window, URL, URLSearchParams});
  const filter = Object.create(window.StrategyFilters.prototype);
  filter.readUrl();
  filter.render = () => {};
  filter.onChange = () => {};
  filter.items = [
    {telemetry: ['Online'], state: ['Normal'], instrument: ['VENUE.A', 'VENUE.B']},
    {telemetry: ['Online'], state: ['Reduce'], instrument: ['VENUE.B']},
    {telemetry: ['Offline'], state: ['Normal'], instrument: ['VENUE.C']},
  ];
  return {filter, window};
}
test('Running requires Online telemetry and excludes Stopped strategies', () => {
  const {filter} = filters();
  filter.items.push({telemetry: ['Online'], state: ['Stopped'], instrument: ['VENUE.D']});
  assert.equal(filter.view, 'online');
  assert.equal(filter.items.filter(item => filter.matches(item)).length, 3);
  filter.view = 'all';
  assert.equal(filter.items.filter(item => filter.matches(item)).length, 4);
  filter.changed();
  filter.readUrl();
  assert.equal(filter.view, 'all');
  filter.view = 'online';
  assert.deepEqual(filter.items.filter(item => filter.matches(item)).map(item => item.instrument[0]), ['VENUE.A', 'VENUE.B', 'VENUE.D']);
  filter.view = 'running';
  for (const telemetry of ['Stale', 'Unknown']) {
    filter.items.push({telemetry: [telemetry], state: ['Normal'], instrument: ['VENUE.C']});
  }
  assert.deepEqual(filter.items.filter(item => filter.matches(item)).map(item => item.instrument[0]), ['VENUE.A', 'VENUE.B']);
  assert.deepEqual(Array.from(filter.options('instrument'), x => [x.value, x.count]), [['VENUE.A', 1], ['VENUE.B', 2], ['VENUE.C', 0], ['VENUE.D', 0]]);
});
test('instrument selections combine with the toggle and counts reflect it', () => {
  const {filter} = filters('?strats=online&instrument=VENUE.B');
  assert.equal(filter.items.filter(item => filter.matches(item)).length, 2);
  assert.deepEqual(Array.from(filter.options('instrument'), x => [x.value, x.count]), [['VENUE.A', 1], ['VENUE.B', 2], ['VENUE.C', 0]]);
  filter.selected.instrument = new Set();
  assert.equal(filter.items.filter(item => filter.matches(item)).length, 0);
});
test('URL round trip preserves the view and instrument selection and clears old filters', () => {
  const {filter, window} = filters('?log=example&levels=8&telemetry=Offline&state=Stopped');
  filter.view = 'running';
  filter.selected.instrument = new Set(['VENUE.A', 'VENUE.B']);
  filter.changed();
  let params = new URL(window.location.href).searchParams;
  assert.equal(params.get('strats'), 'running');
  assert.deepEqual(params.getAll('instrument'), ['VENUE.A', 'VENUE.B']);
  assert.equal(params.has('telemetry'), false);
  assert.equal(params.has('state'), false);
  filter.readUrl();
  assert.equal(filter.view, 'running');
  assert.equal(filter.selected.instrument.size, 2);
  filter.selected.instrument = new Set();
  filter.changed();
  filter.readUrl();
  assert.equal(filter.selected.instrument.size, 0);
  filter.close = () => {};
  filter.click({target: {closest: selector => selector === '[data-reset]' ? {} : null}});
  params = new URL(window.location.href).searchParams;
  assert.equal(filter.view, 'online');
  assert.equal(params.has('strats'), false);
  assert.equal(params.has('instrument'), false);
  assert.equal(params.get('log'), 'example');
  assert.equal(params.get('levels'), '8');
});
