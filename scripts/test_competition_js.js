#!/usr/bin/env node
/* Unit tests for Revenue > Competition (MCX.competitionModel in assets/js/competition.js) on a
   payload of lib/competition.py built from ExchangesDash's data slice
   (scripts/fixtures/competition_page.json, from exchangesdash_competition_20261212.json), and
   against the golden values ExchangesDash's own competition tab gives on it.
   Run:  node scripts/test_competition_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'competition.js']) {
  const file = path.join(__dirname, '..', 'assets', 'js', f);
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.competitionModel;
const D = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'competition_page.json'), 'utf8')).model;
const G = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'exchangesdash_competition_20261212.json'), 'utf8')).golden;

let failed = 0;
function check(name, ok, detail) {
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: ${detail === undefined ? '' : JSON.stringify(detail)}`));
  if (!ok) failed++;
}
const close = (a, b, tol = 1e-6) => (a === null || b === null ? a === b : Math.abs(a - b) <= tol * Math.max(1, Math.abs(b)));

const sub = M.subs({ ord: 100, exp: 30 }, null);
check('defaults without saved shares', sub.ord === 100 && sub.exp === 30);
check('saved shares override', JSON.stringify(M.subs({ ord: 100, exp: 30 }, { ord: 50 })) === '{"ord":50,"exp":30}');
check('out-of-range saved shares are ignored', JSON.stringify(M.subs({ ord: 100, exp: 30 }, { ord: 150, exp: -1 })) === '{"ord":100,"exp":30}');
check('a broken saved value is ignored', JSON.stringify(M.subs({ ord: 100, exp: 30 }, 'x')) === '{"ord":100,"exp":30}');

for (const win of D.window_order) {
  const w = D.windows[win], g = G.wins[win];
  const r = M.risk(w, sub, D.inputs);
  check(`${win}: sessions`, r.days === g.risk.days, [r.days, g.risk.days]);
  check(`${win}: ceiling a day as ExchangesDash`, close(r.ceil, g.risk.ceil / g.risk.days), [r.ceil, g.risk.ceil / g.risk.days]);
  check(`${win}: loss a day as ExchangesDash`, g.loss === null ? r.loss === null : close(r.loss, g.loss / g.risk.days), [r.loss, g.loss]);
  if (g.year) for (const k of ['rev', 'pat', 'eps', 'value']) check(`${win}: a year, ${k}`, close(r.year[k], g.year[k]), [r.year[k], g.year[k]]);
}

const w = D.windows['20d'];
const r0 = M.risk(w, { ord: 0, exp: 0 }, D.inputs), r1 = M.risk(w, { ord: 100, exp: 100 }, D.inputs);
check('no substitution: no loss', r0.loss === 0 && r0.year.value === 0);
check('full substitution: the loss is the ceiling', close(r1.loss, r1.ceil));
check('ordinary + expiry = ceiling', close(r1.ord + r1.exp, r1.ceil));
check('unknown split: no loss', M.risk({ risk: { ...w.risk, ord: null, exp: null, unknown: 2 }, prev_risk: null }, sub, D.inputs).loss === null);
check('no sessions: null', M.risk({ risk: { days: 0 } }, sub, D.inputs) === null);

const l = M.lede(w, M.risk(w, sub, D.inputs), sub);
check('headline names the share', l.head.startsWith('NSE took 3.5% of commodity options premium over '), l.head);
check('deck names the loss and shares', /100% of NSE’s ordinary-day volume and 30%/.test(l.deck) && /MCX loses about ₹/.test(l.deck), l.deck);
check('headline for a to-date window', M.lede(D.windows.mtd, null, sub).head.includes('in Dec 2026 to date'), M.lede(D.windows.mtd, null, sub).head);

const rs = M.riskSeries(D, sub);
const gm = Object.fromEntries(G.risk_months.map(p => [p.month, p]));
check('risk months as ExchangesDash', rs.map(x => x.month).join() === G.risk_months.map(p => p.month).join());
check('risk month shares', rs.every(x => close(x.ord, gm[x.month].ord / gm[x.month].mcx) && close(x.loss, (gm[x.month].ord + 0.3 * gm[x.month].exp) / gm[x.month].mcx)));
const ss = M.shareSeries(D, 'crude', 'prem');
check('crude premium share by month as ExchangesDash', ss.every(x => close(x.v, G.month_share[x.month]['crude/prem'])), ss);

check('₹ Cr text', [M.crText(1234.5), M.crText(12.34), M.crText(1.234), M.crText(0.0123), M.crText(-2.5), M.crText(null)].join('|') === '₹1,235|₹12.3|₹1.23|₹0.012|−₹2.50|—',
  [M.crText(1234.5), M.crText(12.34), M.crText(1.234), M.crText(0.0123), M.crText(-2.5), M.crText(null)]);
check('zero ₹ Cr', M.crText(0) === '₹0');
check('% text', [M.pctText(0.0347), M.pctText(0.123), M.pctText(null)].join('|') === '3.5%|12%|—');
check('pp text', [M.ppText(0.0347, 0.0463), M.ppText(0.2, 0.05), M.ppText(0.1, 0.1), M.ppText(null, 0.1)].join('|') === '−1.2 pp|+15 pp|0.0 pp|—');

console.log(failed ? `\n${failed} FAILED` : '\nAll competition.js tests passed.');
process.exit(failed ? 1 : 0);
