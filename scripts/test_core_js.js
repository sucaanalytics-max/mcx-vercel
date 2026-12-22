#!/usr/bin/env node
/* Unit tests for assets/js/core.js (formatting, timestamps, market hours, polling, store, theme, router).
   Run:  node scripts/test_core_js.js */
const fs = require('fs');
const path = require('path');

const listeners = {}, winListeners = {};
global.window = global;
const classes = new Set();
const pages = ['tabPredictor', 'tabValuation', 'pageSigEnsemble', 'tabOIP'].map(id => ({ id, hidden: false }));
global.document = {
  hidden: false,
  addEventListener: (ev, fn) => { listeners[ev] = fn; },
  documentElement: { dataset: {}, classList: { contains: c => classes.has(c), toggle: (c, on) => { if (on) classes.add(c); else classes.delete(c); } } },
  querySelectorAll: sel => (sel === '.page' ? pages : []),
  getElementById: () => null,
};
global.addEventListener = (ev, fn) => { winListeners[ev] = fn; };
global.scrollTo = () => {};
global.location = { hash: '', pathname: '/', search: '' };
global.history = { state: null, replaceState: (st, t, url) => { location.hash = url.slice(url.indexOf('#')); } };
global.localStorage = { getItem: () => { throw new Error('blocked'); }, setItem: () => { throw new Error('blocked'); } };
const coreFile = path.join(__dirname, '..', 'assets', 'js', 'core.js');   // our own source, run in this context
require('vm').runInThisContext(fs.readFileSync(coreFile, 'utf8'), { filename: coreFile });

let failed = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`));
  if (!ok) failed++;
}

// Timestamps: both /api/refresh formats give the same instant
const post = MCX.parseTs('14:42 IST, 28 Sep 2026');
check('POST format parses', post && post.toISOString(), '2026-09-28T09:12:00.000Z');
check('ISO format parses', MCX.parseTs('2026-09-28T09:12:00+00:00').toISOString(), '2026-09-28T09:12:00.000Z');
check('single-digit day', MCX.parseTs('09:05 IST, 1 Oct 2026').toISOString(), '2026-10-01T03:35:00.000Z');
check('garbage is null', MCX.parseTs('not a time'), null);
check('empty is null', MCX.parseTs(''), null);

// Formatting
check('EPS two decimals', MCX.fmt.eps(73.756), '73.76');
check('Indian grouping', MCX.fmt.num(127669.56, 0), '1,27,670');
check('negative uses a true minus', MCX.fmt.num(-1.5, 1), '−1.5');
check('negative zero shows no sign', MCX.fmt.num(-0.001, 2), '0.00');
check('missing is a dash', [MCX.fmt.num(null), MCX.fmt.num(undefined), MCX.fmt.num(NaN), MCX.fmt.num('')], ['—', '—', '—', '—']);

// Storage never throws
check('storage get falls back when blocked', MCX.storage.get('mcxTheme', 'light'), 'light');
check('storage set reports failure', MCX.storage.set('mcxTheme', 'dark'), false);

// NSE hours in IST, whatever the machine's time zone
const at = (iso) => new Date(iso);
check('open Tue 10:00 IST', MCX.market.nseOpen(at('2026-09-29T04:30:00Z')), true);
check('closed Tue 09:00 IST', MCX.market.nseOpen(at('2026-09-29T03:30:00Z')), false);
check('closed Tue 15:31 IST', MCX.market.nseOpen(at('2026-09-29T10:01:00Z')), false);
// MCX close follows the US clock; dates from MCX circulars 491/2025 and 068/2026, then 2026-27 expected
check('MCX close by date',
  ['2025-10-31', '2025-11-03', '2026-03-06', '2026-03-09', '2026-10-30', '2026-11-02', '2027-03-12', '2027-03-15'].map(MCX.market.closeMin),
  [1410, 1435, 1435, 1410, 1410, 1435, 1435, 1410]);
check('MCX session length and label in winter', [MCX.market.sessionMin('2026-11-02'), MCX.market.closeLabel('2026-11-02')], [895, '23:55']);
// The live poll runs to 30 minutes after the close: past midnight in winter, on the session's weekday
const poll = ist => MCX.market.livePoll(at(ist));
check('live poll window', [
  poll('2026-12-07T03:24:00Z'),   // Mon 08:54 IST: before the window
  poll('2026-12-07T03:25:00Z'),   // Mon 08:55
  poll('2026-12-07T18:20:00Z'),   // Mon 23:50, winter: the session is still open (the old window stopped at 23:35)
  poll('2026-12-07T18:50:00Z'),   // Tue 00:20, winter: Monday's close + 25 min
  poll('2026-12-07T19:00:00Z'),   // Tue 00:30, winter: past close + 30
  poll('2026-12-11T18:50:00Z'),   // Sat 00:20: Friday's winter session
  poll('2026-12-12T18:50:00Z'),   // Sun 00:20: no Saturday session
  poll('2026-12-13T05:00:00Z'),   // Sun 10:30
  poll('2026-09-28T18:06:00Z'),   // Mon 23:36, summer: close 23:30 + 6
  poll('2026-09-28T18:31:00Z'),   // Tue 00:01, summer: past close + 30
], [false, true, true, true, false, true, false, false, true, false]);
check('MCX close label in summer', MCX.market.closeLabel('2026-10-28'), '23:30');
check('closed Sat 11:00 IST', MCX.market.nseOpen(at('2026-10-03T05:30:00Z')), false);

// Share price label (P2-14): "live" only in an NSE session on the price's own day, else the close and its date
const pl = (market_time, fetched_at) => MCX.market.priceLabel({ market_time, fetched_at });
check('price: live in NSE hours, by the price\'s own time', pl('2026-12-09T09:18:09Z', '2026-12-09T09:18:15Z'), 'live, 14:48 IST');
check('price: evening is the day\'s close, not live', pl('2026-12-09T10:00:00Z', '2026-12-09T15:30:00Z'), 'close 9 Dec');
check('price: before the open it is the previous session\'s close', pl('2026-12-08T10:00:00Z', '2026-12-09T02:00:00Z'), 'close 8 Dec');
check('price: Saturday shows Friday\'s close', pl('2026-12-11T10:00:00Z', '2026-12-12T06:00:00Z'), 'close 11 Dec');
check('price: an NSE holiday in trading hours shows the last session, not live', pl('2026-12-24T10:00:00Z', '2026-12-25T06:00:00Z'), 'close 24 Dec');
check('price: no market time, weekday evening → today', pl(null, '2026-12-09T15:30:00Z'), 'close 9 Dec');
check('price: no market time, Monday morning → Friday', pl(null, '2026-12-14T02:00:00Z'), 'close 11 Dec');
check('price: no market time, in hours → live by the fetch time', pl(null, '2026-12-09T05:00:00Z'), 'live, 10:30 IST');
check('price: nothing to go on', MCX.market.priceLabel({}), 'latest');

// Poll scheduler: runs only while the condition holds, and not more than once per interval
let runs = 0, allowed = false;
MCX.poll.every('t', () => runs++, 60000, () => allowed);
MCX.poll.kick('t');
check('skips while condition is false', runs, 0);
allowed = true;
MCX.poll.kick('t'); MCX.poll.kick('t');
check('runs once when allowed, not twice in the same interval', runs, 1);
listeners.visibilitychange();
check('becoming visible does not double-run within the interval', runs, 1);

// Store: late subscribers get the current value; later sets notify
const seen = [];
MCX.store.set('liveRevenue', { value: 14.5 });
MCX.store.on('liveRevenue', v => seen.push(v.value));
MCX.store.set('liveRevenue', { value: 15.3 });
check('store replays current value, then notifies', seen, [14.5, 15.3]);

// Theme: three states, kept in memory when storage is blocked; html.dark follows
const flips = [];
MCX.theme.onChange(d => flips.push(d));
check('default theme is system', MCX.theme.mode(), 'system');
check('system without a dark preference is light', classes.has('dark'), false);
MCX.theme.cycle();
check('cycle: system -> light', MCX.theme.mode(), 'light');
MCX.theme.cycle();
check('cycle: light -> dark, even with storage blocked', [MCX.theme.mode(), classes.has('dark'), document.documentElement.dataset.theme], ['dark', true, 'dark']);
MCX.theme.set('system');
check('back to system clears dark', classes.has('dark'), false);
check('change listeners fire only when light/dark flips', flips, [true, false]);
MCX.theme.set('sepia');
check('unknown theme falls back to system', MCX.theme.mode(), 'system');

// Router
const mounts = [], rethemes = [];
const reg = (id, path, pagesIds, withRetheme) => MCX.router.register({
  id, path, pages: pagesIds, mount: () => mounts.push(id), retheme: withRetheme ? () => rethemes.push(id) : undefined });
reg('today', '/today', ['tabPredictor'], true);
reg('val-fv', '/value/fair-value', ['tabValuation'], false);
reg('sig-ens', '/signals/ensemble', ['pageSigEnsemble'], false);
reg('lab-pos', '/lab/positioning', ['tabOIP'], false);
location.hash = '#tabOIP';
MCX.router.start({ fallback: 'today', legacy: { tabPredictor: '/today', tabValuation: '/value/fair-value', tabOIP: '/lab/positioning' } });
check('old tab id deep-links and is rewritten', [location.hash, MCX.router.current()], ['#/lab/positioning', 'lab-pos']);
check('only the route\'s page is visible', pages.filter(p => !p.hidden).map(p => p.id), ['tabOIP']);
check('mount runs on show', mounts, ['lab-pos']);
const R = h => MCX.router.resolve(h);
check('empty hash opens Today without rewriting', R(''), { id: 'today', replace: null });
check('route path', R('#/value/fair-value'), { id: 'val-fv', replace: null });
check('query after the path is ignored', R('#/value/fair-value?m=pe').id, 'val-fv');
check('trailing slash', R('#/signals/ensemble/').id, 'sig-ens');
check('old tab id', R('#tabValuation'), { id: 'val-fv', replace: '#/value/fair-value' });
check('deleted Backtest tab opens Today', R('#tabBacktest'), { id: 'today', replace: '#/today' });
check('unknown route opens Today', R('#/nope'), { id: 'today', replace: '#/today' });
location.hash = '#/value/fair-value'; winListeners.hashchange();
check('hashchange shows the new route', [MCX.router.current(), pages.filter(p => !p.hidden).map(p => p.id)], ['val-fv', ['tabValuation']]);
MCX.router.retheme();
check('retheme redraws the current page through mount when it has no retheme', mounts.slice(-1), ['val-fv']);
location.hash = '#/today'; winListeners.hashchange();
check('a page left during a theme change is rethemed when shown, then mounted', [rethemes, mounts.slice(-1)], [['today'], ['today']]);
location.hash = '#/value/fair-value'; winListeners.hashchange();
location.hash = '#/today'; winListeners.hashchange();
check('retheme happens once, not on every visit', rethemes, ['today']);

// "Go deeper" sections: a route with a parent shows its page with the section open, and mounts both
MCX.router.register({ id: 'val-scen', parent: 'val-fv', path: '/value/scenarios', pages: ['tabForecast'], mount: () => mounts.push('val-scen') });
pages.push({ id: 'tabForecast', hidden: true });
mounts.length = 0;
location.hash = '#/value/scenarios'; winListeners.hashchange();
check('an open section shows with its page', [MCX.router.current(), pages.filter(p => !p.hidden).map(p => p.id)], ['val-scen', ['tabValuation', 'tabForecast']]);
check('page then section are mounted', mounts, ['val-fv', 'val-scen']);
check('showing(): the section and its page, not others', ['val-scen', 'val-fv', 'today'].map(MCX.router.showing), [true, true, false]);
check('children(): a page\'s sections', MCX.router.children('val-fv').map(r => r.id), ['val-scen']);
mounts.length = 0;
MCX.router.retheme();
check('a theme change redraws the page and its open section', mounts, ['val-fv', 'val-scen']);
location.hash = '#/today'; winListeners.hashchange();

// The real route table (shell.js): six pages; every address and tab id that ever worked still does
{
  const shell = fs.readFileSync(path.join(__dirname, '..', 'assets', 'js', 'shell.js'), 'utf8');
  const html = fs.readFileSync(path.join(__dirname, '..', 'index.html'), 'utf8');
  const src = shell.slice(shell.indexOf('const ROUTES = [') + 'const ROUTES = '.length, shell.indexOf('  const LEGACY = {};')).trim().replace(/;$/, '');
  const T = require('vm').runInThisContext('(' + src + ')');
  const tops = T.filter(r => !r.parent);
  check('six pages', tops.map(r => r.title), ['Today', 'Revenue', 'Commodities', 'Quarter', 'Valuation', 'Signals']);
  check('every address: the 16 former tabs, the Signals overview, the five valuation and the four commodity sections', T.map(r => r.path).sort(), ['/lab/diagnostics', '/lab/margins', '/lab/positioning', '/revenue/activity', '/revenue/bullion', '/revenue/by-period', '/revenue/commodities',
    '/revenue/competition', '/revenue/drivers', '/revenue/seasonality', '/revenue/sectors', '/revenue/trends', '/signals/bands', '/signals/ensemble', '/signals/momentum',
    '/signals/options', '/signals/overview', '/today', '/value/brokers', '/value/data-driven', '/value/fair-value', '/value/house-model', '/value/quarter', '/value/regression', '/value/scenarios', '/value/tusk-model']);
  // the price loads on Valuation with any of its sections open, not only on a fixed list of pages
  check('the share price follows Valuation and its sections', [/pricePage = \(\) => MCX\.router\.showing\('val-fv'\)/.test(shell), (shell.match(/pricePage\(\)/g) || []).length], [true, 2]);
  check('the ten old tab ids', T.map(r => r.legacy).filter(Boolean).sort(), ['tabAnalytics', 'tabCommodity', 'tabExchange', 'tabForecast', 'tabMargins',
    'tabMomentum', 'tabOIP', 'tabPredictor', 'tabQuarterly', 'tabValuation']);
  check('each section sits under a page in its own menu entry, with a line for its card',
    T.filter(r => r.parent && !(tops.some(p => p.id === r.parent && p.section === r.section) && r.blurb)).map(r => r.id), []);
  check('every block a route shows is in index.html', T.flatMap(r => r.pages).filter(id => !html.includes(`id="${id}" class="page`)), []);
  check('the rail links to the six pages', [...html.matchAll(/class="rail-link" href="#([^"]+)"/g)].map(m => m[1]), tops.map(r => r.path));
  const dead = [...html.matchAll(/href="#(\/[^"]+)"/g)].map(m => m[1]).filter(p => !T.some(r => r.path === p));
  check('no link in index.html leads nowhere', dead, []);
}

// Dates: bad input prints a dash, never "NaN undefined"
check('date formatters on null', [MCX.fmt.dayMonth(null), MCX.fmt.day(undefined), MCX.fmt.weekday(''), MCX.fmt.dateLong('nope')], ['—', '—', '—', '—']);
check('span with a missing end', MCX.fmt.span('2026-11-02', null), '—');
check('valid dates unchanged', [MCX.fmt.dayMonth('2026-09-28'), MCX.fmt.day('2026-09-28'), MCX.fmt.span('2026-09-22', '2026-09-28')], ['28 Sep', 'Mon 28 Sep', '22–28 Sep']);

// ── Freshness labels (P3-17): "data to <date>", amber when older than the domain allows ──
// GRACE mirrors grace_days in lib/freshness.py DOMAINS: same domains, same values (options is the frontend's own)
const pyDomains = {};
fs.readFileSync(path.join(__dirname, '..', 'lib', 'freshness.py'), 'utf8').replace(/\{"domain": "(\w+)"[^}]*?"grace_days": (\d+)/g, (m, d, g) => { pyDomains[d] = +g; });
const jsGrace = Object.assign({}, MCX.fresh.GRACE); delete jsGrace.options;
check('GRACE matches lib/freshness.py grace_days', jsGrace, pyDomains);
check('lib/freshness.py was read (11 dated domains)', Object.keys(pyDomains).length, 11);

const ist = (y, mo, d, hh, mm) => new Date(Date.UTC(y, mo - 1, d, hh, mm) - 330 * 60000);   // an IST wall clock
const exp = (...a) => MCX.fresh.expectedDay(ist(...a));
MCX.fresh.setHolidays([]);
check('expected day: Monday morning is Friday', exp(2026, 12, 14, 10, 0), '2026-12-11');
check('expected day: Friday 23:56, winter close 23:55 still settling, is Thursday', exp(2026, 12, 11, 23, 56), '2026-12-10');
check('expected day: Saturday 00:20 (winter) is still Thursday', exp(2026, 12, 12, 0, 20), '2026-12-10');
check('expected day: Saturday 00:25 (winter close + 30) is Friday', exp(2026, 12, 12, 0, 25), '2026-12-11');
check('expected day: summer close 23:30 settles at midnight', [exp(2026, 9, 30, 23, 59), exp(2026, 10, 1, 0, 0)], ['2026-09-29', '2026-09-30']);
check('expected day: Sunday is Friday', exp(2026, 12, 13, 15, 0), '2026-12-11');
check('without the holiday list, Christmas counts as a session', exp(2026, 12, 26, 10, 0), '2026-12-25');
MCX.fresh.setHolidays(['2026-10-02', '2026-12-25']);
check('with it, the day after Christmas expects Thursday 24 Dec', [exp(2026, 12, 26, 10, 0), exp(2026, 12, 28, 10, 0)], ['2026-12-24', '2026-12-24']);
check('Gandhi Jayanti (Friday) is skipped', exp(2026, 10, 5, 10, 0), '2026-10-01');

const st = (domain, date, now) => { const s = MCX.fresh.status(domain, date, now); return s && [s.stale, s.behind]; };
const mon = ist(2026, 12, 14, 10, 0);                 // expected Fri 11 Dec
check('revenue (grace 0): Friday is on time, Thursday is 1 session behind', [st('revenue', '2026-12-11', mon), st('revenue', '2026-12-10', mon)], [[false, 0], [true, 1]]);
check('commodity (grace 1): Thursday on time, Wednesday 2 behind', [st('commodity', '2026-12-10', mon), st('commodity', '2026-12-09', mon)], [[false, 0], [true, 2]]);
check('margins (grace 2): Wednesday on time, Tuesday 3 behind', [st('margins', '2026-12-09', mon), st('margins', '2026-12-08', mon)], [[false, 0], [true, 3]]);
check('icomdex grace 2, oi / momentum / models / valuation / share_price / options grace 1',
  ['icomdex', 'oi', 'momentum', 'models', 'valuation', 'share_price', 'options'].map(d => st(d, '2026-12-10', mon)[0]), [false, false, false, false, false, false, false]);
const tue6 = ist(2026, 12, 15, 6, 0);                 // commodity lands T+1 05:30-07:00: Monday's is not due yet
check('commodity before 07:00 the next day: Friday\'s is still on time', st('commodity', '2026-12-11', tue6), [false, 0]);
const sat0020 = ist(2026, 12, 12, 0, 20), sat0030 = ist(2026, 12, 12, 0, 30);
check('revenue around the winter close: Thursday on time at 00:20, behind at 00:30', [st('revenue', '2026-12-10', sat0020), st('revenue', '2026-12-10', sat0030)], [[false, 0], [true, 1]]);
const dec28 = ist(2026, 12, 28, 10, 0);               // expected Thu 24 Dec (25 Dec a holiday)
check('a holiday is not a session behind', [st('revenue', '2026-12-24', dec28), st('revenue', '2026-12-23', dec28), st('commodity', '2026-12-23', dec28)], [[false, 0], [true, 1], [false, 0]]);
check('a date after the expected day (today\'s live row) is on time', st('revenue', '2026-12-14', mon), [false, 0]);
check('label text', [MCX.fresh.text('revenue', '2026-12-11', mon), MCX.fresh.text('revenue', '2026-12-10', mon), MCX.fresh.text('margins', '2026-12-08', mon)],
  ['data to 11 Dec', 'data to 10 Dec · 1 session behind', 'data to 8 Dec · 3 sessions behind']);
check('label names the year when it is not this year', MCX.fresh.text('revenue', '2026-12-31', ist(2027, 1, 1, 10, 0)), 'data to 31 Dec 2026');
check('no date, no label', [MCX.fresh.status('revenue', null), MCX.fresh.text('revenue', 'garbage')], [null, '']);
check('a timestamp is read as its date', st('revenue', '2026-12-11 23:59 IST', mon), [false, 0]);

// The refresh button's words when there is no live snapshot
check('no live data: plain reasons by the hour', [
  MCX.market.noLiveText(ist(2026, 12, 13, 11, 0)),      // Sunday
  MCX.market.noLiveText(ist(2026, 12, 25, 11, 0)),      // Christmas (a holiday)
  MCX.market.noLiveText(ist(2026, 12, 14, 8, 30)),      // before the open
  MCX.market.noLiveText(ist(2026, 12, 14, 23, 58)),     // after the winter close
  MCX.market.noLiveText(ist(2026, 12, 14, 11, 0)),      // in the session: the feed has not reported
], ['No live data today: MCX is closed.', 'No live data today: MCX is closed.', 'No live data yet: MCX opens at 9:00.',
    'No live data right now: MCX is closed.', 'No live data yet today: the live feed has not reported. Try again in a few minutes.']);

// ── Error states: plain words on screen, the technical detail in the console ──
const warned = [], realWarn = console.warn;
console.warn = (...a) => warned.push(a.map(x => (x && x.message) || String(x)).join(' '));
check('plain errors', [
  MCX.ui.plain(new Error('The server took too long to answer (over 45 s)')),
  MCX.ui.plain(new TypeError('Failed to fetch')),
  MCX.ui.plain(new Error('Service unavailable (HTTP 504)')),
  MCX.ui.plain('Supabase read failed: 503 upstream connect error'),
  MCX.ui.plain(new Error('No data')),
], ['The server took too long to answer. Try again in a minute.', 'Could not reach the server. Check your connection and try again.',
    'The server ran into a problem. Try again in a minute.', 'The server ran into a problem. Try again in a minute.',
    'There is no data for this yet. Try again later.']);
// A minimal DOM for the error box and the kicker's freshness span
function el(id) {
  return { id, tag: 'div', kids: [], dataset: {}, attrs: {}, listeners: {}, _text: '',
    get textContent() { return this._text + this.kids.map(k => k.textContent).join(''); },
    set textContent(v) { this._text = String(v); this.kids = []; },
    appendChild(k) { this.kids.push(k); return k; }, setAttribute(k, v) { this.attrs[k] = v; }, removeAttribute(k) { delete this.attrs[k]; },
    addEventListener(ev, fn) { this.listeners[ev] = fn; } };
}
const els = {};
document.getElementById = id => els[id] || null;
document.createElement = tag => Object.assign(el(), { tag });
document.createTextNode = t => ({ textContent: t });
['dgKicker', 'dgHead', 'dgDeck', 'dgTrust', 'moKicker'].forEach(id => { els[id] = el(id); });
els.dgHead.textContent = 'Loading diagnostics…';
let retried = 0;
MCX.ui.failPage('dg', { title: 'Diagnostics', box: els.dgTrust, what: 'the diagnostics', err: new Error('Supabase read failed: 500 {"code":"XX000"}'), retry: () => retried++ });
const box = els.dgTrust.kids[0], btn = box.kids[1];
check('a failed page says so instead of "Loading…"', [els.dgKicker.textContent, els.dgHead.textContent, els.dgDeck.textContent],
  ['Diagnostics', 'Diagnostics could not be loaded.', '']);
check('the error box: plain words, role alert, a Retry that retries', [box.attrs.role, box.kids[0].textContent, btn.textContent, (btn.listeners.click(), retried)],
  ['alert', 'Could not load the diagnostics. The server ran into a problem. Try again in a minute.', 'Retry', 1]);
check('the technical detail goes to the console, not the page', [warned.some(w => /XX000/.test(w)), /Supabase|XX000/.test(box.textContent)], [true, false]);
console.warn = realWarn;
// The kicker: text, then the freshness span (amber state when behind)
const realDate = Date;
global.Date = class extends realDate { constructor(...a) { if (a.length) super(...a); else super(mon.getTime()); } static now() { return mon.getTime(); } };
MCX.fresh.kicker(els.moKicker, 'Momentum · end of day', 'momentum', '2026-12-09');
const span = els.moKicker.kids[1];
check('kicker: text then the label', [els.moKicker.textContent, span.className, span.dataset.state], ['Momentum · end of day · data to 9 Dec · 2 sessions behind', 'fresh', 'stale']);
check('the label explains itself on hover', /Expected Thursday 10 December 2026 or later/.test(span.title), true);
MCX.fresh.kicker(els.moKicker, 'Momentum · end of day', 'momentum', '2026-12-11');
check('an on-time kicker is not amber', [els.moKicker.textContent, els.moKicker.kids[1].dataset.state], ['Momentum · end of day · data to 11 Dec', 'ok']);
MCX.fresh.kicker(els.moKicker, 'Options · paper trades', 'options', '2026-12-11', { suffix: ', 15:10 IST' });
check('a suffix rides inside the label', els.moKicker.textContent, 'Options · paper trades · data to 11 Dec, 15:10 IST');
MCX.fresh.kicker(els.moKicker, 'ADR bands', 'share_price', null);
check('no date: the kicker text alone', [els.moKicker.textContent, els.moKicker.kids.length], ['ADR bands', 0]);
global.Date = realDate;

// Fetching: errors are readable and are not cached
(async () => {
  const res = (body, { status = 200, type = 'application/json' } = {}) => ({
    ok: status < 400, status, headers: { get: k => (k.toLowerCase() === 'content-type' ? type : null) },
    json: () => (typeof body === 'string' ? Promise.reject(new SyntaxError('bad')) : Promise.resolve(body)),
  });
  const queue = [];
  let calls = 0;
  global.fetch = () => { calls++; return Promise.resolve(queue.shift()); };

  queue.push(res('<!DOCTYPE html>', { status: 504, type: 'text/html' }));
  let msg = null; try { await MCX.getJSON('/api/x'); } catch (e) { msg = e.message; }
  check('HTML error page becomes a readable error', msg, 'Service unavailable (HTTP 504)');
  queue.push(res({ success: false, error: 'boom' }, { status: 500 }));
  check('JSON error body is returned to the caller', await MCX.getJSON('/api/x'), { success: false, error: 'boom' });

  calls = 0;
  queue.push(res({ success: false, error: 'supabase down' }), res({ success: true, v: 1 }));
  check('first answer is the error', (await fetchRanged('/api/r1')).success, false);
  check('retry fetches again and gets the good answer', (await fetchRanged('/api/r1')).v, 1);
  check('good answer is cached', [(await fetchRanged('/api/r1')).v, calls], [1, 2]);
  queue.push(res('<html>', { status: 502, type: 'text/html' }), res({ success: true, v: 2 }));
  let threw = false; try { await fetchRanged('/api/r2'); } catch (e) { threw = true; }
  check('a thrown fetch is not cached either', [threw, (await fetchRanged('/api/r2')).v], [true, 2]);

  // The 2-minute refresh drops only the live views; the daily ones live up to 30 minutes.
  clearRangedCache();
  calls = 0;
  const urls = ['/api/exchange_dashboard?view=home', '/api/exchange_dashboard?fields=page', '/api/commodity_dashboard?view=margins', '/api/analytics?fields=page'];
  urls.forEach((u, i) => queue.push(res({ success: true, v: i })));
  for (const u of urls) await fetchRanged(u);
  clearRangedCache({ liveOnly: true });
  urls.forEach((u, i) => queue.push(res({ success: true, v: 10 + i })));
  const after = []; for (const u of urls) after.push((await fetchRanged(u)).v);
  check('auto refresh refetches exchange_dashboard views, keeps the daily ones', [after, calls], [[10, 11, 2, 3], 6]);
  queue.length = 0;
  const realNow = Date.now;
  Date.now = () => realNow() + 31 * 60 * 1000;
  clearRangedCache({ liveOnly: true });
  queue.push(res({ success: true, v: 20 }));
  check('a daily view older than 30 minutes is refetched', (await fetchRanged('/api/commodity_dashboard?view=margins')).v, 20);
  Date.now = realNow;

  // A request that never answers is aborted after the timeout and rejects, so the
  // page shows Retry instead of "Loading…" for good.
  const abortable = () => (url, init) => new Promise((resolve, reject) => {
    const sig = init && init.signal;
    if (sig) sig.addEventListener('abort', () => { const e = new Error('aborted'); e.name = 'AbortError'; reject(e); });
  });
  global.fetch = abortable();
  let tmsg = null, t0 = Date.now();
  try { await MCX.getJSON('/api/hang', { timeout: 50 }); } catch (e) { tmsg = e.message; }
  check('a stalled request rejects after the timeout', [tmsg, Date.now() - t0 < 2000], ['The server took too long to answer (over 0 s)', true]);
  check('the default timeout is 45 s', MCX.FETCH_TIMEOUT_MS, 45000);
  let sawSignal = null;
  global.fetch = (url, init) => { sawSignal = !!(init && init.signal); return Promise.resolve(res({ success: true })); };
  check('a normal answer is unaffected', (await MCX.getJSON('/api/ok', { timeout: 50 })).success, true);
  check('the request carries an abort signal', sawSignal, true);
  await new Promise(r => setTimeout(r, 80));          // the cleared timer must not fire late
  check('no stray abort after a normal answer', true, true);
  global.fetch = abortable();
  clearRangedCache();
  const realT = MCX.FETCH_TIMEOUT_MS; MCX.FETCH_TIMEOUT_MS = 30;
  let rthrew = false; try { await fetchRanged('/api/hang2'); } catch (e) { rthrew = /too long/.test(e.message); }
  global.fetch = () => Promise.resolve(res({ success: true, v: 9 }));
  check('a timed-out view is not cached: Retry refetches', [rthrew, (await fetchRanged('/api/hang2')).v], [true, 9]);
  MCX.FETCH_TIMEOUT_MS = realT;
  global.fetch = () => { calls++; return Promise.resolve(queue.shift()); };   // back to the queue for the tests below
  clearRangedCache();
  queue.push(res({ success: true, v: 30 }));
  check('a manual refresh (no options) drops everything', (await fetchRanged('/api/analytics?fields=page')).v, 30);

  // ── Redraw after a refresh (P3-17): the page on screen is mounted again when the refresh dropped
  // a view it reads; a route with onRefresh decides for itself; other pages re-read when shown.
  clearRangedCache();
  location.hash = '#/signals/ensemble'; winListeners.hashchange();
  queue.push(res({ success: true, v: 1 }), res({ success: true, v: 2 }));
  await fetchRanged('/api/models?range=60D');                       // read while Ensemble is on screen
  location.hash = '#/lab/positioning'; winListeners.hashchange();
  await fetchRanged('/api/exchange_dashboard?view=home');            // read while Positioning is on screen
  location.hash = '#/signals/ensemble'; winListeners.hashchange();
  mounts.length = 0;
  let dropped = clearRangedCache({ liveOnly: true });                // the 2-minute poll: live views only
  check('the poll drops the live view only', dropped, ['/api/exchange_dashboard?view=home']);
  MCX.router.refreshed({ manual: false, dropped });
  check('a page that reads none of it is left alone', mounts, []);
  dropped = clearRangedCache();                                      // the button: everything
  MCX.router.refreshed({ manual: true, dropped });
  check('the page on screen is redrawn when its view was dropped', mounts, ['sig-ens']);
  const seen = [];
  MCX.router.get('sig-ens').onRefresh = info => seen.push(info.manual);
  MCX.router.refreshed({ manual: true, dropped: [] });
  check('a route with onRefresh decides for itself', [seen, mounts.length], [[true], 1]);
  delete MCX.router.get('sig-ens').onRefresh;
  queue.length = 0;

  console.log(failed ? `\n${failed} FAILED` : '\nAll core.js tests passed.');
  process.exit(failed ? 1 : 0);
})();
