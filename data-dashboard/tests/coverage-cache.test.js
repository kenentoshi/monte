const test = require('node:test');
const assert = require('node:assert/strict');
const { cachedCatalogValue } = require('../lib/coverage-cache');
const { loadCoverageFromBucket, loadCoverageFromDatabase, buildCatalogConfigFromEnv } = require('../lib/coverage-core');

test('cache shares concurrent loads, expires, and retries errors', async () => {
  const fetch = () => {};
  let calls = 0;
  const load = async () => ++calls;
  assert.deepEqual(await Promise.all([cachedCatalogValue(fetch, 'x', 1000, load), cachedCatalogValue(fetch, 'x', 1000, load)]), [1, 1]);
  await cachedCatalogValue(fetch, 'expired', -1, load);
  assert.equal(await cachedCatalogValue(fetch, 'expired', 1000, load), 3);
  await assert.rejects(cachedCatalogValue(fetch, 'fail', 1000, async () => { throw Error('offline'); }));
  assert.equal(await cachedCatalogValue(fetch, 'fail', 1000, load), 4);
});

test('extending a filtered range fetches only the added day and preserves other exchange options', async () => {
  const config = buildCatalogConfigFromEnv({MARKET_DATA_S3_ENDPOINT:'https://example.com',MARKET_DATA_S3_BUCKET:'test',MARKET_DATA_S3_ACCESS_KEY_ID:'key',MARKET_DATA_S3_SECRET_ACCESS_KEY:'secret'});
  const keys = ['KURU/MONUSDC/default/2026-06-22/manifest.json','KURU/MONUSDC/default/2026-06-23/manifest.json','BINANCE/BTCUSDT/default/2026-06-22/manifest.json'];
  const calls = [];
  const fetch = async url => {
    calls.push(url.pathname + url.search);
    if (url.search) return {ok:true,text:async()=>`<ListBucketResult>${keys.map(key=>`<Contents><Key>fal/catalog/v1/${key}</Key></Contents>`).join('')}</ListBucketResult>`};
    const parts=url.pathname.split('/'); const day=parts.at(-2);
    return {ok:true,text:async()=>JSON.stringify({exchange:parts[4],instrument:parts[5],segments:[{closed:true,start_ns:Date.parse(day)*1e6,end_ns:Date.parse(day)*1e6+1e9,path:'a',byte_size:10}]})};
  };
  const ns=day=>Date.parse(day)*1e6;
  const first=await loadCoverageFromBucket(config,ns('2026-06-22'),ns('2026-06-23'),fetch,{exchanges:['KURU']});
  assert.equal(calls.length,2);
  assert.equal(first.exchanges[0].name,'KURU1');
  assert.equal(first.available_instruments.length,2);
  const second=await loadCoverageFromBucket(config,ns('2026-06-22'),ns('2026-06-24'),fetch,{exchanges:['KURU']});
  assert.equal(calls.length,3);
  assert.equal(second.file_count,2);
  await loadCoverageFromBucket(config,ns('2026-06-22'),ns('2026-06-24'),fetch,{exchanges:[]});
  assert.equal(calls.length,3);
  await loadCoverageFromBucket(config,ns('2026-06-22'),ns('2026-06-24'),fetch);
  assert.equal(calls.length,4);
  await loadCoverageFromBucket(config,ns('2026-06-22'),ns('2026-06-24'),fetch,{exchanges:['KURU'],refresh:true});
  assert.equal(calls.length,7);
});

test('database exchange filter is parameterized and options cover all exchanges', async () => {
  const calls=[];
  const result=await loadCoverageFromDatabase({query:async(sql,params)=>{calls.push({sql,params});return calls.length===1?[]:[{exchange:'BINANCE',venue_symbol:'BTCUSDT'}];},tableName:'"segments"',sourceLabel:'test',colo:'fal',startNs:1,endNs:2,exchanges:['KURU']});
  assert.match(calls[0].sql,/ANY\(\$4::text\[\]\)/);
  assert.deepEqual(calls[0].params,['2','1','fal',['KURU']]);
  assert.equal(result.available_instruments[0].exchange,'BINANCE');
});

test('compact summaries preserve overlapping coverage and filter families without file or interval arrays', () => {
  const {scanCatalogRows, summarizeCoverage} = require('../lib/coverage-core');
  const rows=[['KURU','KURU1.MONUSDC','MONUSDC',0,6],['KURU','KURU1.WETHUSDC','WETHUSDC',4,10],['BINANCE','BINANCE.ETHUSDT','ETHUSDT',2,8]].map(([exchange,instrument_id,venue_symbol,segment_start_ns,segment_end_ns])=>({exchange,instrument_id,venue_symbol,segment_start_ns,segment_end_ns,stream:'events',object_key:instrument_id,byte_size:100}));
  const original=scanCatalogRows({rows,sourceLabel:'test',startNs:0,endNs:10,generatedAtNs:0});
  const compact=summarizeCoverage(original);
  assert.equal(compact.covered_ns,10);
  assert.equal(compact.file_count,3);
  assert.equal(compact.data_size_bytes,300);
  for(const exchange of compact.exchanges) for(const instrument of exchange.instruments) {
    assert.equal(instrument.streams,undefined);
    assert.equal(instrument.periods,undefined);
    assert.equal(instrument.period_summary.count,1);
  }
  const eth=summarizeCoverage(original,['ETH']);
  assert.equal(eth.file_count,2);
  assert.equal(eth.covered_ns,8);
  assert.equal(eth.data_size_bytes,200);
  assert.equal(summarizeCoverage(original,[]).exchange_count,0);
  assert.ok(original.exchanges[0].instruments[0].streams);
});

test('daily squares include empty dates and union overlapping streams with clipped boundary days', () => {
  const {scanCatalogRows, summarizeCoverage} = require('../lib/coverage-core');
  const ns=date=>Date.parse(date)*1e6;
  const rows=[['2026-06-22T12:00Z','2026-06-23T06:00Z'],['2026-06-22T18:00Z','2026-06-23T12:00Z'],['2026-06-25T00:00Z','2026-06-25T03:00Z']].map(([a,b],i)=>({exchange:'KURU',instrument_id:'KURU1.MONUSDC',venue_symbol:'MONUSDC',segment_start_ns:ns(a),segment_end_ns:ns(b),stream:String(i),object_key:String(i),byte_size:10}));
  const result=summarizeCoverage(scanCatalogRows({rows,sourceLabel:'test',startNs:ns('2026-06-22T12:00Z'),endNs:ns('2026-06-25T06:00Z'),generatedAtNs:0}));
  assert.deepEqual(result.daily_dates,['2026-06-22','2026-06-23','2026-06-24','2026-06-25']);
  assert.deepEqual(result.exchanges[0].instruments[0].daily_coverage,[100,50,0,50]);
  const midnight=summarizeCoverage(scanCatalogRows({rows,sourceLabel:'test',startNs:ns('2026-06-22T00:00Z'),endNs:ns('2026-06-23T00:00Z'),generatedAtNs:0}));
  assert.deepEqual(midnight.daily_dates,['2026-06-22']);
  assert.deepEqual(midnight.exchanges[0].instruments[0].daily_coverage,[50]);
});

test('the family filter groups namespaced and pool instruments by their base asset', () => {
  const {scanCatalogRows, summarizeCoverage} = require('../lib/coverage-core');
  const rows=['HYPERLIQUID.XYZ.GOLDUSDCP','UNIV4.143.MONUSDC_500','KURU1.MONUSDC'].map(instrument_id=>({exchange:instrument_id.split('.')[0],instrument_id,segment_start_ns:0,segment_end_ns:10,stream:'events',object_key:instrument_id,byte_size:100}));
  const coverage=scanCatalogRows({rows,sourceLabel:'test',startNs:0,endNs:10,generatedAtNs:0});
  assert.equal(summarizeCoverage(coverage,['GOLD']).file_count,1);
  assert.equal(summarizeCoverage(coverage,['MON']).file_count,2);
});

test('family filters group Pendle expiries and recognize native pool quotes', () => {
  const { scanCatalogRows, summarizeCoverage } = require('../lib/coverage-core');
  const rows = [
    ['SLIPSTREAM', '99901.KNTQHYPE_200'],
    ['PENDLE', '143.PT_SUSDE_28JAN2027_123456'],
    ['PENDLELOB', '143.PT_SUSDE_25MAR2027_9BF15C'],
    ['PENDLE', '143.YT_SUSDE_28JAN2027_123456'],
  ].map(([exchange, venue_symbol]) => ({
    exchange, venue_symbol, instrument_id: exchange + '.' + venue_symbol,
    segment_start_ns: 0, segment_end_ns: 10, stream: 'events', object_key: venue_symbol, byte_size: 100,
  }));
  const coverage = scanCatalogRows({ rows, sourceLabel: 'test', startNs: 0, endNs: 10, generatedAtNs: 0 });
  assert.equal(summarizeCoverage(coverage, ['KNTQ']).file_count, 1);
  assert.equal(summarizeCoverage(coverage, ['PT-SUSDE']).file_count, 2);
  assert.equal(summarizeCoverage(coverage, ['YT-SUSDE']).file_count, 1);
});
