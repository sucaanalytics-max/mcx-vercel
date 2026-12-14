#!/usr/bin/env node
/* Unit tests for Revenue > Drivers (MCX.driversModel in assets/js/drivers.js) on a payload of
   lib/adr_bridge.py (scripts/fixtures/adr_bridge_month.json: synthetic sessions, Jun-Dec 2026).
   Run:  node scripts/test_drivers_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'drivers.js']) {
  const file = path.join(__dirname, '..', 'assets', 'js', f);
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.driversModel;
const D = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'adr_bridge_month.json'), 'utf8'));

let failed = 0;
function check(name, ok, detail) {
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: ${detail === undefined ? '' : JSON.stringify(detail)}`));
  if (!ok) failed++;
}
const close = (a, b, tol = 5e-4) => Math.abs(a - b) <= tol;

const v = M.view(D, 'month', 'prev', null);
check('the latest period is shown by default', v.row.key === '2026-12-01' && v.p.partial === true, v.row.key);
check('compared with the month before', v.p0.key === '2026-11-01');
check('a month to date is compared like for like: the first as many sessions', v.p0.like_for_like === true && v.p0.sessions === v.p.sessions && v.p0.of === 21, [v.p0.sessions, v.p0.of]);
check('a complete month is compared with the whole month before', !M.view(D, 'month', 'prev', '2026-11-01').p0.like_for_like);
check('short name for heads', M.shortName(v.p0) === 'Nov 2026, first 8' && M.shortName(M.view(D, 'month', 'prev', '2026-11-01').p0) === 'Oct 2026');
check('compare names', M.compareName(v.p0, 'month', 'prev') === 'the first 8 sessions of Nov 2026'
  && M.compareName(v.p0, 'month', 'yoy') === 'the first 8 sessions of Nov 2026, a year earlier');
check('a picked period is shown', M.view(D, 'month', 'prev', '2026-09-01').row.key === '2026-09-01');
check('an unknown pick falls back to the latest', M.view(D, 'month', 'prev', '2020-01-01').row.key === '2026-12-01');
check('no grain: null', M.view(D, 'week', 'prev', null) === null);

const st = M.steps(v, 'month', 'prev');
check('waterfall: start, four drivers, end', st.map(s => s.key).join() === 'start,fut,vol,price,recon,end');
check('waterfall starts at the like-for-like base', close(st[0].to, v.p0.adr, 1e-12) && st[0].sub === 'first 8 sessions', st[0]);
check('waterfall ends where the period is', close(st[4].to, v.p.adr), [st[4].to, v.p.adr]);
check('each step starts where the last ended', st.slice(2, 5).every((s, i) => close(s.from, st[i + 1].to, 1e-12)));

const dr = M.driverRows(v);
const byKey = Object.fromEntries(dr.map(r => [r.key, r]));
check('driver effects add up to the change', close(byKey.fut.effect + byKey.vol.effect + byKey.price.effect + byKey.recon.effect, byKey.total.effect));
check('options revenue row = volume + price', close(byKey.opt.effect, byKey.vol.effect + byKey.price.effect));
check('premium per ₹100 of notional', close(byKey.price.l1, v.p.prem / v.p.notl * 100, 1e-12));
check('shares of the change add to 100%', close(byKey.fut.share + byKey.vol.share + byKey.price.share + byKey.recon.share, 100, 0.05));

const gr = M.groupRows(v, D.groups);
check('six groups in order', gr.rows.map(r => r.key).join() === 'GOLD,SILVER,CRUDEOIL,NATURALGAS,BASE,OTHER');
check('groups add to futures + options', close(gr.all.total, v.row.b.fut + v.row.b.opt));
check('groups\' volume = total volume + mix', close(gr.all.vol, gr.vol + gr.mix));

const l = M.lede(v, 'month', 'prev');
check('headline names the period to date and the comparison', /^Revenue averaged ₹[\d.,]+ Cr a session in Dec 2026 to date, (up|down) ₹[\d.,]+ Cr on the first 8 sessions of Nov 2026\.$/.test(l.head), l.head);
check('deck lists the three drivers, largest first', /^[A-Z][^,]+ (added|took off) ₹[\d.,]+ Cr, .+ and .+\. An option cost ₹[\d.]+ per ₹100 of notional, against ₹[\d.]+\./.test(l.deck), l.deck);
check('deck says the comparison is like for like', l.deck.includes('Like for like: the 8 sessions so far against the first 8 of the 21 in Nov 2026, so the expiries still to come count on neither side.'), l.deck);
const lf = M.lede(M.view(D, 'month', 'prev', '2026-11-01'), 'month', 'prev');
check('a complete month: plain comparison, no like-for-like line', /in Nov 2026, (up|down) ₹[\d.,]+ Cr on Oct 2026\.$/.test(lf.head) && !lf.deck.includes('Like for like'), lf);
check('weeks carry the expiry-cycle caveat; months do not', M.lede(v, 'week', 'prev').deck.includes('read them together') && !l.deck.includes('read them together'));
const ly = M.lede(M.view(D, 'month', 'yoy', null), 'month', 'yoy');
check('year-earlier comparisons need a year of data (none in this fixture)', ly === null);

const h = M.historyRows(v, 3);
check('history: the last n, oldest first', h.length === 3 && h[2].key === '2026-12-01' && h[0].key === '2026-10-01', h.map(r => r.key));
check('history: all', M.historyRows(v, null).length === v.rows.length);
check('signed rupees use the minus sign', M.signedCr(-1.234) === '−₹1.23' && M.signedCr(0.5) === '+₹0.50');
check('a value that rounds to zero has no sign', M.signedCr(-0.001) === '₹0.00' && M.cr(-0.001) === '₹0.00' && M.cr(-0.012) === '−₹0.01');
const vdoc = { daily_keys: ['ovx', 'gvz'], daily: [['2026-11-30', 40, 20], ['2026-12-01', 30, null], ['2026-12-09', 34, 24], ['2026-12-11', 99, 99]] };
const pv = M.periodVix({ from: '2026-12-01', to: '2026-12-10' }, vdoc);
check('OVX / GVZ averaged over the period\'s sessions, nulls skipped', pv.ovx === 32 && pv.gvz === 24, pv);
check('no closes in the period: null', M.periodVix({ from: '2027-01-01', to: '2027-01-05' }, vdoc).ovx === null);

if (failed) { console.log(`\n${failed} FAILED`); process.exit(1); }
console.log('\nAll Drivers page tests passed.');
