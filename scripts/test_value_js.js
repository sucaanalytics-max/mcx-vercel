#!/usr/bin/env node
/* Unit tests for the Earnings & value pages' wording and calculations (MCX.valueModel in
   assets/js/value.js). Fixture: /api/quarterly on 29 Sep 2026 with the revenue-basis block.
   Run:  node scripts/test_value_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'value_tusk.js', 'value.js']) {
  const file = path.join(__dirname, '..', 'assets', 'js', f);   // our own sources, run in this context
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.valueModel;

let failed = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`));
  if (!ok) failed++;
}

const D = {
  actuals: [{ quarter: 'Q4 FY26', pat_cr: 530 }, { quarter: 'Q1 FY27', pat_cr: 413 }],
  current_quarter: { quarter: 'Q2 FY27', trading_days_elapsed: 64, trading_days_total: 66, today_in_remaining: true, pat_projected_cr: 456.7 },
  non_fo: { share: 0.0873, share_from: 'Q1 FY27', estimate_cr: 65.3, pat_projected_cr: 500.6 },
  backtest: {
    rows: [-27.9, -19.1, -53.1, -32.1, -19.1].map((m, i) => ({ miss_fo_cr: m, miss_all_cr: [2.0, 3.7, -10.9, 22.3, 23.5][i] })),
    miss_fo_avg_cr: -30.3, miss_all_avg_cr: 8.1, abs_miss_fo_avg_cr: 30.3, abs_miss_all_avg_cr: 12.5,
  },
};

const fo = M.quarterLede(D, 'fo');
check('F&O headline', fo.head, 'On F&O revenue alone, the model projects Q2 profit of ₹456.7 Cr, with two sessions to go, including today.');
check('F&O deck: vs last quarter and the one-sided past miss', fo.deck,
  'That would be 11% above Q1’s reported ₹413 Cr. This basis leaves out non-F&O revenue, and it has come in below reported profit in each of the last five quarters, by ₹30 Cr on average.');
const all = M.quarterLede(D, 'all');
check('including non-F&O headline', all.head, 'Including non-F&O revenue, the model projects Q2 profit of ₹500.6 Cr, with two sessions to go, including today.');
check('including non-F&O deck', all.deck,
  'Non-F&O revenue is estimated at ₹65.3 Cr, 8.7% of F&O revenue as in Q1 FY27. That would put profit 21% above Q1’s reported ₹413 Cr. On this basis the model has missed reported profit by ₹13 Cr on average over the last five quarters, landing above it in four of them.');

const done = JSON.parse(JSON.stringify(D));
done.current_quarter.trading_days_elapsed = 66; done.current_quarter.today_in_remaining = false;
check('quarter over', M.quarterLede(done, 'fo').head, 'On F&O revenue alone, the model projects Q2 profit of ₹456.7 Cr, with the quarter’s trading complete.');
const one = JSON.parse(JSON.stringify(D));
one.current_quarter.trading_days_elapsed = 65; one.current_quarter.today_in_remaining = false;
check('one session, not today', M.quarterLede(one, 'fo').head, 'On F&O revenue alone, the model projects Q2 profit of ₹456.7 Cr, with one session to go.');

const mixed = JSON.parse(JSON.stringify(D));
mixed.backtest.rows[0].miss_fo_cr = 5;
check('when F&O only was not low every time, it says so', M.quarterLede(mixed, 'fo').deck.split('. ').slice(1).join('. '),
  'This basis leaves out non-F&O revenue; over the last five quarters it missed reported profit by ₹30 Cr on average, landing below it in four.');

const adj = M.adjusted(D);
check('both bases adjusted for past misses', [Math.round(adj.fo), Math.round(adj.all), adj.close], [487, 493, true]);
check('no adjustment without the non-F&O basis', M.adjusted(Object.assign({}, D, { non_fo: null })), null);

// Fair value
const fvd = { bear: 2442.46, base: 2981.27, bull: 3520.07 };
check('data-driven signal rules', [2400, 2800, 3000, 3300, 3600].map(p => M.ddSignal(p, fvd)), ['DEEP_VALUE', 'UNDERVALUED', 'FAIR', 'OVERVALUED', 'STRETCHED']);
const chainD = { diluted_shares_cr: 25.451, pat_margin: 0.55, non_fo_rev_cr: 374.5, trading_days: 256 };
check('revenue priced in at the data-driven multiple', Math.round(M.revenuePricedIn(3337.6, 40.06, chainD) * 100) / 100, 13.6);

// Tusk house model: the sheet, exactly (₹15.00 × 258, 42 / 48 / 54×, 18% then 9%)
const INP = { adr_fy28: 15, days_fy28: 260, non_fo_fy26: 211.06, other_income_fy26: 127.05, growth_fy27: 0.2, growth_fy28: 0.15,
              margin: 0.57, pe: { bear: 42, base: 48, bull: 54 }, disc_fy28: 0.18, disc_today: 0.09, method: 'fixed' };
const R0 = o => ({ bear: Math.round(o.bear), base: Math.round(o.base), bull: Math.round(o.bull) });
const sheet = M.houseCalc(Object.assign({}, INP, { days_fy28: 258 }), 25.451, '2026-09-29');
check('sheet: operating, other operating, other income, total, PAT', [sheet.op, sheet.nonFo, sheet.other, sheet.total, sheet.pat].map(Math.round), [3870, 291, 175, 4337, 2472]);
check('sheet: FY28 targets', R0(sheet.fy28), { bear: 4079, base: 4662, bull: 5245 });
check('sheet: FY27 targets', R0(sheet.fy27), { bear: 3457, base: 3951, bull: 4445 });
check('sheet: today (bear and bull as shown; base 3,624.5)', [Math.round(sheet.today.bear), Math.round(sheet.today.base * 10) / 10, Math.round(sheet.today.bull)], [3171, 3624.5, 4078]);
// The house defaults: 260 sessions
const hc = M.houseCalc(INP, 25.451, '2026-09-29');
check('house defaults today, same as lib/house_model.py', R0(hc.today), { bear: 3193, base: 3650, bull: 4106 });
const pro = M.houseCalc(Object.assign({}, INP, { method: 'prorata' }), 25.451, '2026-09-29');
check('pro-rata: 18% × 183 / 365 = 9.02%', [pro.daysLeft, Math.round(pro.step2 * 10000) / 100], [183, 9.02]);
check('pro-rata after 31 Mar 2027 is zero', M.houseCalc(Object.assign({}, INP, { method: 'prorata' }), 25.451, '2027-04-15').step2, 0);
check('breakeven: the FY28 revenue per day at which the base case equals ₹3,263.5', Math.round(M.breakevenAdr(3263.5, INP, 25.451, hc) * 100) / 100, 13.22);
check('house state bands', [2900, 3300, 3500, 3700, 3900, 4300].map(p => M.houseState(p, hc.today)), ['deep', 'under', 'near', 'near', 'over', 'stretched']);

const V = { snapshot: { fair_value: fvd, eps_chain: { ma45_rev_cr: 11.99 } }, pe_bands: { mean: 40.06 } };
const fl = M.fvLede(3263.5, hc.today, INP, V);
check('fair value headline', fl.head, 'The Tusk house model values MCX at ₹3,650 a share, 12% above the price; the data-driven view puts it at ₹2,981, 9% below.');
check('fair value deck', fl.deck, 'At ₹3,264, the price sits between the house bear case (₹3,193 at 42×) and base case (₹3,650 at 48×), and 9% above the data-driven base of ₹2,981. '
  + 'The house case rests on ₹15.00 Cr a day in FY28, against ₹11.99 Cr over the last 45 days, and on 42–54× FY28 earnings, against the stock’s own median of 40.1× run-rate earnings.');
check('near the base case', M.fvLede(3600, hc.today, INP, V).head, 'The Tusk house model values MCX at ₹3,650 a share, close to the price; the data-driven view puts it at ₹2,981, 17% below.');
// Live case, 30 Nov 2026: 8.15% and 8.53% would read "8%" and "9%", so both get a decimal.
const Vclose = { snapshot: { fair_value: Object.assign({}, fvd, { base: 3635 }), eps_chain: { ma45_rev_cr: 14.31 } }, pe_bands: { mean: 40.06 } };
check('close gaps get one decimal', M.fvLede(3974, hc.today, INP, Vclose).head, 'The Tusk house model values MCX at ₹3,650 a share, 8.2% below the price; the data-driven view puts it at ₹3,635, 8.5% below.');

// Scenarios: trailing EPS from the last four reported quarters
const acts = [{ quarter: 'Q1 FY26', pat_cr: 203 }, { quarter: 'Q2 FY26', pat_cr: 197 }, { quarter: 'Q3 FY26', pat_cr: 401 }, { quarter: 'Q4 FY26', pat_cr: 530 }, { quarter: 'Q1 FY27', pat_cr: 413 }];
const tt = M.ttm(acts, 25.451);
check('TTM EPS = (197 + 401 + 530 + 413) / 25.451', [Math.round(tt.eps * 100) / 100, tt.from, tt.to], [60.55, 'Q2 FY26', 'Q1 FY27']);
check('no TTM with under four quarters', M.ttm(acts.slice(0, 3), 25.451), null);

// Scenarios: the arithmetic moved from legacy.js
const A = { days: 256, opex: 700, other: 126, tax: 20.3, shares: 25.451 };
const y = M.yearModel(12.62, 42, A);
check('a year at ₹12.62 Cr a day: revenue, PAT, EPS, price', [Math.round(y.annualRev * 100) / 100, Math.round(y.pat * 100) / 100, Math.round(y.eps * 100) / 100, Math.round(y.price * 10) / 10],
  [3230.72, 2117.41, 83.2, 3494.2]);
check('a loss year books no tax and no profit', [M.yearModel(1, 42, A).tax, M.yearModel(1, 42, A).pat], [0, 0]);
const im = M.impliedBy(3232, 12.62, 42, A);
check('what ₹3,232 implies: revenue per day at 42×, P/E at ₹12.62 Cr', [Math.round(im.rev * 1000) / 1000, Math.round(im.pe * 100) / 100], [11.841, 38.85]);
const tr = M.trendRow({ adr: 11.2, days: 256, other: 336, margin: 60, pe: 42 }, 25.451);
check('FY27 trend row', [Math.round(tr.op * 10) / 10, Math.round(tr.tot * 10) / 10, Math.round(tr.eps * 100) / 100, Math.round(tr.px)], [2867.2, 3203.2, 75.51, 3172]);
const cr = M.caseRow({ growth: 10, adr: 11.2, other: 336, margin: 60, pe: 48 }, 256, 25.451, 18, 3232);
check('FY27 case with 10% growth, 48×, discounted 18%', [Math.round(cr.tot * 10) / 10, Math.round(cr.eps * 100) / 100, Math.round(cr.px), Math.round(cr.upside * 10) / 10, Math.round(cr.target)],
  [3489.9, 82.27, 3949, 22.2, 3347]);

// Fair value: the regression cross-check as bear / base / bull (/api/valuation on 7 Dec 2026, rounded)
const REG = { value: 3501, low: 2649, high: 4627, bear: 3036, base: 3501, bull: 4037, sd_pct: 14.17, n: 513 };
const rcs = M.regressionCases(REG, 4112.3);
const r1 = v => Math.round(v * 10) / 10;
check('regression cases in order', rcs.map(c => [c.k, c.value]), [['bear', 3036], ['base', 3501], ['bull', 4037]]);
check('regression cases: % from the line', rcs.map(c => r1(c.fromLine)), [-13.3, 0, 15.3]);
check('regression cases: % against the price', rcs.map(c => r1(c.vsPrice)), [-26.2, -14.9, -1.8]);
check('regression cases without a price: no comparison', M.regressionCases(REG, null).map(c => c.vsPrice), [null, null, null]);
check('a payload from before the cases: null', M.regressionCases({ value: 3501, low: 2649, high: 4627 }, 4112.3), null);
check('no regression: null', M.regressionCases(null, 4112.3), null);

// Scenarios: the starting inputs come only from /api/valuation's scenario_defaults
// (lib/mcx_config.py SCENARIO_DEFAULTS). Fails if numbers come back into value.js or index.html.
{
  const src = fs.readFileSync(path.join(__dirname, '..', 'assets', 'js', 'value.js'), 'utf8');
  const a = src.indexOf('//  Scenarios'), b = src.indexOf('MCX.value = {');
  const sc = src.slice(a, b);
  const decl = sc.slice(sc.indexOf('const SC = {'), sc.indexOf('};', sc.indexOf('const SC = {')));
  check('the SC declaration holds no numbers', decl.match(/\d+(\.\d+)?/g), null);
  const keys = 'rev|pe|opex|other|tax|adr|days|margin|growth|disc|bearRev|bearPe|bullRev|bullPe';
  check('no input key gets a literal number in the Scenarios code',
    sc.match(new RegExp(`\\b(${keys})\\s*:\\s*-?\\d`, 'g')), null);
  check('no old default value in the Scenarios code', sc.match(/\b(12\.62|51\.5|13\.5|403|336|280|700|126|20\.3)\b/g), null);
  check('defaults are read from the API', /v\.scenario_defaults/.test(sc), true);
  const html = fs.readFileSync(path.join(__dirname, '..', 'index.html'), 'utf8');
  check('the sliders carry no starting value in index.html',
    ['fcRevSlider', 'fcRevInput', 'fcPeSlider', 'fcPeInput'].filter(id => new RegExp(`id="${id}"[^>]*\\svalue=`).test(html)), []);
}

// Tusk model (ExchangesDash's Valuation Model): MCX.tuskModel re-prices /api/valuation's tusk
// payload exactly as lib/tusk_valuation.py did (fixture pinned by scripts/test_tusk_valuation.py)
{
  const T = MCX.tuskModel;
  const P = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'tusk_payload_20261211.json'), 'utf8'));
  const c = T.calc(P, P.inputs, P.shares_cr);
  const r0 = a => a.map(x => Math.round(x));
  const asArr = o => [o.bear, o.base, o.bull];
  check('tusk: 45 DMA blend matches Python', r0(c.dma.avg), asArr(P.dma.avg));
  check('tusk: estimate blend matches Python', r0(c.est.avg), asArr(P.est.avg));
  check('tusk: each method matches', ['reg', 'ratio', 'adr'].map(k => r0(c.dma.vals[k])), ['reg', 'ratio', 'adr'].map(k => asArr(P.dma.rows[k])));
  check('tusk: FY28 ADR and EPS', [Math.round(c.am.adrFY * 1e4) / 1e4, Math.round(c.am.eps * 100) / 100], [P.adr_model.adr_fy, P.adr_model.eps]);
  check('tusk: golden base (ExchangesDash, 11 Dec 2026)', r0(c.dma.avg), [3503, 4028, 4549]);
  const noEst = T.calc(P, Object.assign({}, P.inputs, { adr_estimate_cr: null }), P.shares_cr);
  check('tusk: no estimate = one table', [noEst.estIsDma, r0(noEst.est.avg)], [true, r0(c.dma.avg)]);
  const w0 = T.calc(P, Object.assign({}, P.inputs, { weights_pct: { regression: 0, ratio: 0, adr_model: 100 } }), P.shares_cr);
  check('tusk: weights 0/0/100 give the ADR model', r0(w0.dma.avg), asArr(P.adr_model.now));
  check('tusk: quarter label', T.parseQuarter('Q3 FY 2027'), { q: 3, fy: 2027 });
}

// ── The price board (22 Dec 2026's figures) ──
{
  const row = (group, name, lo, base, hi, x) => Object.assign({ group, name, lo, base, hi }, x);
  const R = [row('model', 'House model', 3165, 3618, 4070), row('model', 'Data-driven', 3317, 3809, 4301, { dma: true }), row('model', 'Tusk model at 45-day average', 3502, 4029, 4552, { dma: true }),
    row('model', 'Scenario', 2172, 2998, 3939), row('check', 'Regression', 3127, 3601, 4147, { wlo: 2730, whi: 4750, dma: true })];
  const l = M.boardLede(R, 4000, 14.616);
  check('board headline counts valuations only, not cross-checks', l.head, 'Three of four valuations put MCX below its price of ₹4,000; their base cases run from ₹2,998 to ₹4,029.');
  check('board deck: extremes, and which rows share an input', l.deck, 'Lowest: Scenario. Highest: Tusk model at 45-day average. Three rows start from the same 45-day average revenue (₹14.62 Cr a day), so their agreement is not independent confirmation: Data-driven, Tusk model at 45-day average, Regression.');
  check('board headline: all, one and none below', [5000, 3000, 2500].map(p => M.boardLede(R, p).head.split(' MCX ')[0] + ' ' + M.boardLede(R, p).head.split(' MCX ')[1].split(' its')[0]),
    ['All four valuations put below', 'One of four valuations puts below', 'All four valuations put at or above']);
  check('board without rows or a price', [M.boardLede([], 4000).head, M.boardLede(R, null).head], ['', '']);
  const k = M.boardScale(R, 4000);
  check('board scale covers every range and the price', [k.lo, k.hi, k.ticks, k.pos(k.lo), k.pos(k.hi)], [2000, 5000, [2000, 3000, 4000, 5000], 0, 100]);
  check('board scale: outer ranges and a price outside every bar', [M.boardScale(R, 6200).hi, M.boardScale([row('check', 'x', 3000, 3500, 4000, { wlo: 900, whi: 4100 })], 3000).lo], [7000, 0]);
  check('section headlines', [M.valueHead('It puts MCX', 3809, 4000), M.valueHead('It puts MCX', 4029, 4000), M.valueHead('It puts MCX', 4010, 4000)],
    ['It puts MCX at ₹3,809 a share, 5% below the price.', 'It puts MCX at ₹4,029 a share, 1% above the price.', 'It puts MCX at ₹4,010 a share, level with the price.']);
  const A = { days: 256, opex: 878, other: 169, tax: 23.4, shares: 25.4992 };
  const c = M.scenarioCases(12.05, 42, { bearRev: -15, bearPe: -10, bullRev: 15, bullPe: 10 }, A);
  check('scenario cases move revenue and P/E together', c.map(x => [x.n, Math.round(x.rv * 10) / 10, +x.p.toFixed(1)]), [['Bear', 10.2, 37.8], ['Base', 12.1, 42], ['Bull', 13.9, 46.2]]);
  check('scenario base is one year at the inputs', c[1].m.price, M.yearModel(12.05, 42, A).price);
}

console.log(failed ? `\n${failed} FAILED` : '\nAll value model tests passed.');
process.exit(failed ? 1 : 0);
