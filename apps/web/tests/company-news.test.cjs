// Offline tests exercise both the production merge helper and the actual async page.
const assert = require('node:assert/strict');
const { test } = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const Module = require('node:module');
const ts = require('typescript');

function loadTs(filename, mocks = {}) {
  const instance = new Module(filename, module);
  instance.filename = filename;
  instance.paths = Module._nodeModulePaths(path.dirname(filename));
  const originalRequire = instance.require.bind(instance);
  instance.require = (name) => Object.hasOwn(mocks, name) ? mocks[name] : originalRequire(name);
  instance._compile(ts.transpileModule(fs.readFileSync(filename, 'utf8'), {
    compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS,
      jsx: ts.JsxEmit.ReactJSX, esModuleInterop: true },
    fileName: filename,
  }).outputText, filename);
  return instance.exports;
}
const helper = loadTs(path.join(__dirname, '../lib/company-news.ts'));
const { mergeCompanyNews: merge } = helper;
const article = (title, ts = '2026-10-02T12:00:00Z', extra = {}) => ({
  title, ts, url: `https://publisher.example/articles/${encodeURIComponent(title)}`, ...extra,
});

test('old nonempty archive cannot hide current core news; history remains available', () => {
  const old = article('Retained August article', '2026-08-17T21:16:00Z', { summary: 'History', s: .2 });
  const fresh = article('Current article', undefined, { source: 'Publisher', provider: 'yahoo_public', s: -.4 });
  const result = merge({ article_count: 360, articles: [old] }, { news: [fresh] });
  assert.deepEqual(result.news.map(x => x.title), ['Current article', 'Retained August article']);
  assert.equal(result.total, 2);
  assert.equal(result.latestArticleAt, '2026-10-02T12:00:00.000Z');
  assert.equal(result.news[0].provider, 'yahoo_public');
  assert.equal(result.news[1].summary, 'History');
});

test('newer archive articles also win; neither source has unconditional priority', () => {
  assert.equal(merge({ articles: [article('New')] }, { news: [article('Old', '2026-08-17')] }).news[0].title, 'New');
});

test('sort and deduplicate before limiting, even when freshest row is last in a large archive', () => {
  const old = Array.from({ length: 200 }, (_, i) => article(`Old ${i}`, '2026-08-17'));
  const result = merge({ articles: [...old, article('Newest')] }, { news: [old[0]] }, 160);
  assert.equal(result.news[0].title, 'Newest');
  assert.equal(result.news.length, 160);
  assert.equal(result.total, 201);
});

test('actual timezone ordering, not lexicographic ordering of input timestamps', () => {
  const result = merge([article('Earlier', '2026-10-02T12:00:00+02:00')], [article('Later', '2026-10-02T11:00:00Z')]);
  assert.equal(result.news[0].title, 'Later');
});

test('legacy headline/date/link fields and offset-less times are UTC', () => {
  const result = merge(null, { news: [{ headline: 'Legacy', date: '2026-10-02 12:00:00', link: 'https://x.example/a' }] });
  assert.equal(result.news[0].ts, '2026-10-02T12:00:00.000Z');
  assert.equal(result.news[0].url, 'https://x.example/a');
});

test('malformed rows, dates and titles cannot displace valid current news', () => {
  const result = merge({ articles: [null, 'junk', {}, article('Bad', 'invalid'), article('Bad day', '2026-02-30'),
    article('Bad time', '2026-10-02T99:00:00Z'), article('   '), { ts: '2026-10-02', title: {} }] }, [article('Valid')]);
  assert.equal(result.total, 1);
  assert.equal(result.news[0].title, 'Valid');
});

test('missing, empty, or malformed feed does not block the other feed', () => {
  for (const missing of [null, undefined, {}, [], { articles: 'broken' }]) {
    assert.equal(merge(missing, [article('A')]).total, 1);
    assert.equal(merge([article('A')], missing).total, 1);
  }
  assert.deepEqual(merge(null, {}), { news: [], total: 0, latestArticleAt: null });
});

test('same normalized headline across providers on the same day is one article', () => {
  const result = merge([article('Company beats estimates!', undefined, { url: 'https://one.example/a' })],
    [article('COMPANY beats estimates', undefined, { url: 'https://two.example/b' })]);
  assert.equal(result.total, 1);
});

test('identical recurring headlines on different days with different URLs stay distinct', () => {
  assert.equal(merge([article('Daily update', '2026-10-01', { url: 'https://x.example/1' })],
    [article('Daily update', '2026-10-02', { url: 'https://x.example/2' })]).total, 2);
});

test('canonical URL dedup removes trackers but keeps article identity query parameters', () => {
  assert.equal(merge([article('Original', undefined, { url: 'https://www.x.example/a/?utm_source=feed#top' })],
    [article('Revised', undefined, { url: 'http://x.example/a?fbclid=tracking' })]).total, 1);
  assert.equal(merge([article('First', undefined, { url: 'https://finnhub.io/api/news?id=1' })],
    [article('Second', undefined, { url: 'https://finnhub.io/api/news?id=2' })]).total, 2);
});

test('homepages are not article identifiers', () => {
  assert.equal(merge([article('First', undefined, { url: 'https://x.example/' })],
    [article('Second', undefined, { url: 'https://x.example/' })]).total, 2);
});

test('transitive headline/URL duplicates collapse to a single group', () => {
  assert.equal(merge([article('A', undefined, { url: 'https://x.example/1' }), article('B', undefined, { url: 'https://x.example/2' })],
    [article('A', undefined, { url: 'https://x.example/2' })]).total, 1);
});

test('duplicate keeps summary and an actual zero score with its probability triple', () => {
  const probs = { pos: .2, neu: .6, neg: .2 };
  const result = merge([article('Same', '2026-10-02T10:00:00Z', { s: 0, sentiment_label: 'Neutral', probs, summary: 'Rich summary' })],
    [article('Same', '2026-10-02T12:00:00Z')]);
  assert.equal(result.total, 1);
  assert.equal(result.news[0].summary, 'Rich summary');
  assert.equal(result.news[0].s, 0);
  assert.deepEqual(result.news[0].probs, probs);
  assert.equal(result.news[0].sentiment_label, 'Neutral');
});

test('a revised headline sharing a URL must not inherit the old headline score', () => {
  const url = 'https://x.example/article';
  const result = merge([article('Old wording', '2026-10-01', { url, s: .9, sentiment_label: 'Positive' })],
    [article('Revised wording', '2026-10-02', { url })]);
  assert.equal(result.news[0].title, 'Revised wording');
  assert.equal(result.news[0].s, null);
  assert.equal(result.news[0].sentiment_label, undefined);
});

test('missing or invalid sentiment stays missing, never neutral zero', () => {
  for (const s of [null, undefined, '', ' ', false, NaN, Infinity, 2]) {
    const row = merge([article('A', undefined, { s, sentiment_label: 'Neutral' })], null).news[0];
    assert.equal(row.s, null);
    assert.equal(row.sentiment_label, undefined);
  }
});

test('non-HTTP links are not published as executable links', () => {
  assert.equal(merge([article('A', undefined, { url: 'javascript:alert(1)' })], null).news[0].url, '');
});

test('inputs are not mutated, including nested scoring fields', () => {
  const input = { articles: [article('A', undefined, { probs: { pos: .6, neu: .3, neg: .1 }, s: .5 })] };
  const before = structuredClone(input);
  merge(input, input).news[0].probs.pos = 0;
  assert.deepEqual(input, before);
});

test('invalid limits are rejected', () => {
  for (const limit of [0, -1, 1.5, NaN]) assert.throws(() => merge(null, null, limit), RangeError);
});


const workspace = loadTs(path.join(__dirname, '../lib/company-workspace.ts'), {
  './company-news': helper,
  './company-data': { fetchCompanyJson: async () => null },
});
test('workspace retains merged news, newest date, original score and missing observation semantics', () => {
  const core = { news: [article('October core')], dates: ['2026-10-01'], close: [10], S: [0.9] };
  const archive = { article_count: 360, articles: [article('August archive', '2026-08-17', { s: -.3 })] };
  const history = { dates: ['2026-10-01', '2026-10-02'], close: [10, 11], S: [0.4, 0], sentiment_observed: [false, true] };
  const earnings = { symbol: 'MSFT', calls: [], earnings_history: [{ reported_eps: 1.2 }] };
  const result = workspace.assembleCompanyWorkspace(core, archive, history, earnings);
  assert.deepEqual(result.news.map(row => row.title), ['October core', 'August archive']);
  assert.equal(result.newsTotal, 2);
  assert.equal(result.latestArticleAt, '2026-10-02T12:00:00.000Z');
  assert.equal(result.news[1].s, -.3);
  assert.ok(Number.isNaN(result.series.sentiment[0]));
  assert.equal(result.series.sentiment[1], 0);
  assert.deepEqual(result.earnings, earnings);
});
test('missing archive does not suppress available core news', () => {
  const result = workspace.assembleCompanyWorkspace({ news: [article('Current core')] }, null, null, {});
  assert.equal(result.news[0].title, 'Current core');
});
test('both static routes keep symbol URLs but never read or embed heavyweight payloads', async () => {
  const element = (type, props) => ({ type, props });
  for (const [file, mock, component] of [
    ['../app/ticker/[symbol]/page.tsx', './CompanyWorkspaceClient', 'CompanyWorkspaceClient'],
    ['../app/earnings/[symbol]/page.tsx', '../../ticker/[symbol]/CompanyWorkspaceClient', 'EarningsWorkspaceClient'],
  ]) {
    const reads = [];
    const page = loadTs(path.join(__dirname, file), {
      'node:fs/promises': { readFile: async filename => {
        reads.push(filename);
        if (filename.endsWith('/v5/universe.json')) return JSON.stringify({ companies: [{ ticker: 'MSFT', name: 'Microsoft' }] });
        if (filename.endsWith('/_tickers.json')) return '["AAPL"]';
        throw new Error('Static render must not read full company data');
      } },
      [mock]: { [component]: component },
      'react/jsx-runtime': { jsx: element, jsxs: element },
    });
    const rendered = await page.default({ params: { symbol: 'MSFT' } });
    assert.equal(rendered.type, component);
    assert.deepEqual(rendered.props, { symbol: 'MSFT', company: { ticker: 'MSFT', name: 'Microsoft' } });
    assert.ok(reads.every(filename => filename.endsWith('/v5/universe.json')));
    assert.deepEqual(await page.generateStaticParams(), [{ symbol: 'AAPL' }, { symbol: 'MSFT' }]);
    assert.ok(reads.every(filename => filename.endsWith('/v5/universe.json') || filename.endsWith('/_tickers.json')));
  }
});

const data = loadTs(path.join(__dirname, '../lib/company-data.ts'), { './paths': { dataUrl: p => '/market-sentiment-web/data/' + p } });
const { gzipSync } = require('node:zlib');
test('packed browser response decodes exactly and accepts plain transport-decoded JSON', async () => {
  const raw = JSON.stringify({ score: -0.123456789012345, missing: null, articles: ['Unicode 中', 'escaped "quote"'] });
  assert.deepEqual(await data.decodePackedJson(new Response(gzipSync(raw))), JSON.parse(raw));
  assert.deepEqual(await data.decodePackedJson(new Response(raw)), JSON.parse(raw));
  await assert.rejects(data.decodePackedJson(new Response('<html>error</html>')));
});
test('production packed fetch, local plain fallback, and explicit upstream errors', async () => {
  const originalFetch = global.fetch;
  const observed = [];
  try {
    global.fetch = async url => {
      observed.push(url);
      return new Response(gzipSync('{"score":0.25,"missing":null}'));
    };
    assert.deepEqual(await data.fetchCompanyJson('v5/news/MSFT.json'), { score: .25, missing: null });
    assert.deepEqual(observed, ['/market-sentiment-web/data/v5/news/MSFT.json.gz']);
    observed.length = 0;
    global.fetch = async url => {
      observed.push(url);
      return url.endsWith('.gz') ? new Response(null, { status: 404 }) : new Response('{"articles":[]}');
    };
    assert.deepEqual(await data.fetchCompanyJson('v5/news/MSFT.json'), { articles: [] });
    assert.deepEqual(observed, ['/market-sentiment-web/data/v5/news/MSFT.json.gz', '/market-sentiment-web/data/v5/news/MSFT.json']);
    global.fetch = async () => new Response(null, { status: 404 });
    assert.equal(await data.fetchCompanyJson('v5/history/MISSING.json'), null);
    global.fetch = async () => new Response(null, { status: 503 });
    await assert.rejects(data.fetchCompanyJson('v5/news/MSFT.json'), /503/);
  } finally {
    global.fetch = originalFetch;
  }
});

test('production capacity offload falls back only to pinned immutable source and caches it', async () => {
  const oldFetch = global.fetch;
  const oldSnapshot = process.env.NEXT_PUBLIC_DATA_SNAPSHOT;
  const snapshot = 'b'.repeat(40);
  const calls = [];
  try {
    process.env.NEXT_PUBLIC_DATA_SNAPSHOT = snapshot;
    const pinned = loadTs(path.join(__dirname, '../lib/company-data.ts'), { './paths': { dataUrl: p => '/market-sentiment-web/data/' + p } });
    global.fetch = async (url, options) => {
      calls.push([url, options.cache]);
      return url.endsWith('.gz') ? new Response(null, { status: 404 }) : new Response('{"score":-0.4,"missing":null}');
    };
    assert.deepEqual(await pinned.fetchCompanyJson('v5/news/MSFT.json'), { score: -.4, missing: null });
    assert.deepEqual(calls, [
      ['/market-sentiment-web/data/v5/news/MSFT.json.gz', 'no-cache'],
      ['https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/' + snapshot + '/apps/web/public/data/v5/news/MSFT.json', 'force-cache']
    ]);
    calls.length = 0;
    global.fetch = async (url) => { calls.push(url); return new Response(null, { status: 503 }); };
    await assert.rejects(pinned.fetchCompanyJson('v5/news/MSFT.json'), /503/);
    assert.equal(calls.length, 1);
    global.fetch = async () => new Response(null, { status: 404 });
    assert.equal(await pinned.fetchCompanyJson('v5/news/MISSING.json'), null);
  } finally {
    global.fetch = oldFetch;
    if (oldSnapshot === undefined) delete process.env.NEXT_PUBLIC_DATA_SNAPSHOT;
    else process.env.NEXT_PUBLIC_DATA_SNAPSHOT = oldSnapshot;
  }
});
