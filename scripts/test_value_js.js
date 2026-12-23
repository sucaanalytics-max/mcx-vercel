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

{
  // ── The Quarter page: /api/quarterly on 22 Dec 2026, cut to what the four answers read ──
  const r2 = v => (v === null ? null : Math.round(v * 100) / 100);
  const act = (quarter, q_num, pat_cr, fo_revenue_cr) => ({ quarter, q_num, fy: quarter.slice(3), pat_cr, fo_revenue_cr });
  const back = [['Q1 FY26', 0.75, 192.8, 203], ['Q1 FY26', 1, 202.3, 203], ['Q3 FY26', 0, 268.7, 401], ['Q3 FY26', 0.75, 353.3, 401], ['Q3 FY26', 1, 378.7, 401], ['Q2 FY27', 0, null, 455], ['Q2 FY27', 0.75, 456.1, 455], ['Q2 FY27', 1, 480.2, 455]]
    .map(([quarter, point, pat_projected_cr, reported_pat_cr]) => ({ quarter, point, pat_projected_cr, reported_pat_cr }));
  const Q = (o = {}, cq = {}, nf = {}) => ({
    actuals: [act('Q4 FY25', 4, 135), act('Q1 FY26', 1, 203), act('Q2 FY26', 2, 197), act('Q3 FY26', 3, 401, 607), act('Q4 FY26', 4, 530, 811), act('Q1 FY27', 1, 413, 646), act('Q2 FY27', 2, 455, 741)],
    current_quarter: { quarter: 'Q3 FY27', label: 'Dec 2026', q_num: 3, fy: 'FY27', trading_days_elapsed: 58, trading_days_total: 65, today_in_remaining: true, missing_dates: [], completion_pct: 89.2, results_due: '2027-02-14',
      revenue_actual_cr: 796.75, revenue_projected_cr: 886.73, pat_projected_cr: 524.7, pat_low_cr: 567.9, pat_high_cr: 630.1, ...cq },
    non_fo: { share: 0.0794, pat_projected_cr: 568.9, pat_low_cr: 548.2, pat_high_cr: 600.5, ...nf },
    expense_model: { variable_pct: 18.3, pat_slope: 0.7688 }, runrate_backtest: { rows: back },
    fy_projection: { fy: 'FY27', is_complete: false, quarters_actual: [{ quarter: 'Q1 FY27', pat_cr: 413 }, { quarter: 'Q2 FY27', pat_cr: 455 }], projected_quarter: { quarter: 'Q3 FY27', pat_cr: 568.9, basis: 'all' }, fy_pat_cr: 1436.9, fy_eps: 56.35, diluted_shares_cr: 25.4992 }, ...o });
  const BROKERS = [['HDFC', 61.4], ['Haitong', 76.6], ['IIFL', 69.5], ['ICICI', 71.7], ['Motilal', 65.5], ['UBS', 61.1], ['No estimate', null]].map(([broker, eps27]) => ({ broker, eps27, report_date: '2026-05-12' }));
  const now = Q(), v = M.quarterView(now), c = M.changeOf(now, v), y = M.yearOf(now, BROKERS);
  check('headline: what, against what, and how open it is', M.quarterHead(v, c), {
    head: 'Q3 profit is heading for about ₹569 Cr, 25% above Q2, and little can change it now.',
    deck: 'The likely range is ₹548 to 601 Cr. ₹797 Cr of F&O revenue is booked, 90% of the projection, with seven sessions to go, including today. Results are due by 14 Feb.' });
  check('still to come: profit on booked revenue, ₹1 Cr a day over the rest, the pace needed', [c.key, Math.round(c.floor), r2(c.perDay), r2(c.pace)], ['LITTLE', 508, 4.75, 12.85]);
  check('F&O revenue that matches last quarter’s profit', Math.round(c.match), 719);
  const stage = (booked, elapsed = 40) => { const d = Q({}, { revenue_actual_cr: booked, trading_days_elapsed: elapsed }); return M.changeOf(d, M.quarterView(d)).key; };
  check('how much can change: 85% and 60% of the projection booked', [886.73 * 0.85 + 0.01, 886.73 * 0.85 - 0.01, 886.73 * 0.6 + 0.01, 886.73 * 0.6 - 0.01, 0].map(x => stage(x)), ['LITTLE', 'SOME', 'SOME', 'LOT', 'LOT']);
  check('all sessions in: only the results are left', stage(886.73, 65), 'DONE');
  const headAt = (cq, nf, o) => { const d = Q(o, cq, nf), w = M.quarterView(d); return M.quarterHead(w, M.changeOf(d, w)).head; };
  check('headline while some, or a lot, can change', [headAt({ revenue_actual_cr: 600 }), headAt({ revenue_actual_cr: 100 })],
    ['Q3 profit is heading for about ₹569 Cr, 25% above Q2, and some of it can still change.', 'Q3 profit is heading for about ₹569 Cr, 25% above Q2, but a lot can still change.']);
  check('headline when the range straddles last quarter, and when profit is level', [headAt({}, { pat_projected_cr: 470, pat_low_cr: 440, pat_high_cr: 500 }), headAt({}, { pat_projected_cr: 455.4, pat_low_cr: 440, pat_high_cr: 500 })],
    ['Q3 profit is heading for about ₹470 Cr, 3% above Q2, but the likely range is too wide to call it.', 'Q3 profit is heading for about ₹455 Cr, level with Q2, but the likely range is too wide to call it.']);
  check('headline on the last evening', headAt({ trading_days_elapsed: 65 }), 'Q3 trading is complete: profit is estimated at about ₹569 Cr, 25% above Q2.');
  const only = Q({ non_fo: null }), ov = M.quarterView(only);
  check('without the non-F&O estimate the deck says so, and the model card stays blank', [M.quarterHead(ov, M.changeOf(only, ov)).deck.includes('This leaves out non-F&O revenue, which could not be estimated.'), M.modelOf(only, ov)], [true, null]);

  const m = M.modelOf(now, v);
  check('model: misses by stage, the largest, and direction', m.stages.map(s => [s.point, s.n, r2(s.avg), r2(s.max), s.ok, s.of]), [[0, 1, 32.99, 32.99, 1, 1], [0.75, 3, 5.72, 11.9, 3, 3], [1, 3, 3.81, 5.56, 3, 3]]);
  check('model: read between the stages either side', r2(m.miss), r2(m.a.avg + (m.b.avg - m.a.avg) * (0.892 - 0.75) / 0.25));
  const mAt = pct => { const d = Q({}, { completion_pct: pct }); const x = M.modelOf(d, M.quarterView(d)); return [x.a.point, x.b.point, r2(x.miss)]; };
  check('model: on a stage, that stage; between stages with one missing, the nearest measured', [mAt(75), mAt(0), mAt(50)], [[0.75, 0.75, 5.72], [0, 0, 32.99], [0, 0.75, r2(32.993 + (5.718 - 32.993) * 0.5 / 0.75)]]);

  check('year: this year’s average quarter against each estimate', [y.n, y.ahead, r2(y.pace), y.mid, y.top.broker, M.yearAnswer(y)], [6, 5, 75.13, 67.5, 'Haitong', 'Ahead of 5 of 6']);
  check('year: what Q4 has to earn, beside last year’s Q4', [y.toCome, Math.round(y.needMid.total), Math.round(y.needTop.total), y.ago.pat_cr], [['Q4'], 284, 516, 530]);
  check('year: ahead of all, behind all, no estimates, no feed', [M.yearAnswer(M.yearOf(now, [{ eps27: 50 }, { eps27: 60 }])), M.yearAnswer(M.yearOf(now, [{ eps27: 90 }, { eps27: 95 }])), M.yearOf(now, [{ eps28: 90 }]), M.yearOf(now, null)], ['Ahead of all two', 'Behind all two', null, null]);
  const half = M.yearOf(Q({ fy_projection: { ...now.fy_projection, quarters_actual: [{ quarter: 'Q1 FY27', pat_cr: 413 }], projected_quarter: { quarter: 'Q2 FY27', pat_cr: 455 }, fy_pat_cr: 868 } }), BROKERS);
  check('year: two quarters to come share what is left', [half.toCome, Math.round(half.needMid.per), half.ago], [['Q3', 'Q4'], Math.round((67.5 * 25.4992 - 868) / 2), null]);
  const full = M.yearOf(Q({ fy_projection: { ...now.fy_projection, is_complete: true, projected_quarter: null, quarters_actual: [1, 2, 3, 4].map(n => ({ quarter: `Q${n} FY27`, pat_cr: 480 })), fy_pat_cr: 1920, fy_eps: 75.3 } }), BROKERS);
  check('year: complete, nothing left to earn', [full.complete, full.toCome, r2(full.pace)], [true, [], 75.3]);
  check('levels: today', M.quarterLevels(v, c, y).map(l => [l.what, l.now, l.level]), [
    ['Q3 profit matches Q2’s ₹455 Cr', '₹797 Cr of F&O revenue booked', '₹719 Cr, already passed'],
    ['Q3 trading ends', '7 sessions left', '31 December 2026'], ['Q3 results', 'Still trading', 'Due by 14 Feb 2027'],
    ['FY27 reaches the middle estimate, ₹67.50 a share', '₹56.35 a share after three quarters', '₹284 Cr from Q4'],
    ['FY27 reaches the highest estimate, ₹76.60 a share', '₹56.35 a share after three quarters', '₹516 Cr from Q4']]);

  // ── January: Q3 has finished, its results are not in, Q4 is two sessions old ──
  const JAN = Q({ awaiting: { current_quarter: { ...now.current_quarter, trading_days_elapsed: 65, completion_pct: 100, revenue_actual_cr: 884.5, revenue_projected_cr: 884.5 }, non_fo: { share: 0.0794, pat_projected_cr: 567.4, pat_low_cr: 545.5, pat_high_cr: 581.5 } },
    fy_projection: { ...now.fy_projection, awaiting_quarter: { quarter: 'Q3 FY27', pat_cr: 567.4 }, projected_quarter: { quarter: 'Q4 FY27', pat_cr: 492.7 }, fy_pat_cr: 1928.1, fy_eps: 75.61 } },
    { quarter: 'Q4 FY27', label: 'Mar 2027', q_num: 4, trading_days_elapsed: 2, trading_days_total: 64, completion_pct: 3.1, results_due: '2027-05-30', revenue_actual_cr: 25.08, revenue_projected_cr: 791.4 }, { pat_projected_cr: 492.7, pat_low_cr: 426.9, pat_high_cr: 726.3 });
  const jv = M.quarterView(JAN), jr = M.quarterView(JAN, true), jy = M.yearOf(JAN, BROKERS), jc = M.changeOf(JAN, jv), rc = M.changeOf(JAN, jr);
  check('January: the finished quarter leads', M.quarterHead(jv, jc), { head: 'Q3 trading is complete: profit is estimated at about ₹567 Cr, 25% above Q2.', deck: 'The likely range is ₹546 to 582 Cr. Results are due by 14 Feb.' });
  check('January: Q4 is set against Q3’s estimate, not Q2', [jr.p.key, jr.p.prev.quarter, jr.p.prev.estimated, M.quarterHead(jr, rc).head], ['CLOSE', 'Q3 FY27', true, 'Q4 profit is heading for about ₹493 Cr, 13% below Q3, but the likely range is too wide to call it.']);
  check('January: the model card reads the end for Q3 and the start for Q4', [M.modelOf(JAN, jv).b.point, M.modelOf(JAN, jr).a.point], [1, 0]);
  check('January: all four quarters count, and Q4 is what is still open', [jy.counted.map(x => x.state), jy.toCome, Math.round(jy.needMid.total), jy.heading.pat_cr], [['reported', 'reported', 'estimated', 'projected'], ['Q4'], 286, 492.7]);
  check('January: levels', [M.quarterLevels(jv, jc, jy).map(l => l.level), M.quarterLevels(jr, rc, jy)[0].level.replace(/₹[\d.]+ Cr a day/, 'PACE')], [['Due by 14 Feb 2027', '₹286 Cr from Q4', '₹518 Cr from Q4'], '₹902 Cr, PACE from here']);
  const gap = M.quarterView({ ...JAN, awaiting: { ...JAN.awaiting, current_quarter: { ...JAN.awaiting.current_quarter, trading_days_elapsed: 64, missing_dates: ['2026-12-31'] } } });
  check('a finished quarter with a missing day is still over, and says so', [gap.over, M.quarterHead(gap, null).deck], [true, 'The likely range is ₹546 to 582 Cr. One session has no revenue recorded yet and is estimated. Results are due by 14 Feb.']);
}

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
