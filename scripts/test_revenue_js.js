#!/usr/bin/env node
/* Unit tests for the Revenue pages' calculations (MCX.revenueModel in assets/js/revenue.js).
   Fixtures are taken from /api/exchange_dashboard and /api/commodity_dashboard on 29 Sep 2026.
   Run:  node scripts/test_revenue_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'revenue.js']) {
  const file = path.join(__dirname, '..', 'assets', 'js', f);   // our own sources, run in this context
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.revenueModel;

let failed = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`));
  if (!ok) failed++;
}

// Trends
const Q = [
  { quarter: 'Q2 FY27', trading_days: 64, avg_fut: 2.64, avg_opt: 8.61, avg_total: 11.25, qoq_total: 11.0, yoy_total: 117.0, yoy_fut: 51.0, yoy_opt: 152.0 },
  { quarter: 'Q1 FY27', trading_days: 64, avg_fut: 2.5, avg_opt: 7.59, avg_total: 10.09, qoq_total: -8.0, yoy_total: 60.0, yoy_fut: 10.0, yoy_opt: 90.0 },
  { quarter: 'Q4 FY26', trading_days: 61, avg_fut: 3.7, avg_opt: 7.3, avg_total: 11.0 },
  { quarter: 'Q3 FY26', trading_days: 63, avg_fut: 2.9, avg_opt: 5.7, avg_total: 8.6 },
  { quarter: 'Q2 FY26', trading_days: 64, avg_fut: 1.75, avg_opt: 3.42, avg_total: 5.17 },
];
const t = M.trendsLede(Q);
check('trends headline', t.head, 'Revenue is averaging ₹11.25 Cr a day this quarter, more than double a year ago.');
check('trends deck names both comparisons and the options shift', t.deck,
  'That is 117% above Q2 FY26 and 11% above Q1 FY27. Options drive the growth: 77% of revenue this quarter, up from 66% a year ago.');
const young = [Object.assign({}, Q[0], { quarter: 'Q3 FY27', trading_days: 2, yoy_total: null, qoq_total: null }), ...Q];
check('under 5 sessions into a quarter, it speaks about the last full one', M.trendsLede(young).head,
  'Q2 FY27 averaged ₹11.25 Cr a day, more than double a year ago.');
check('growth under 100% is given as a percentage', M.trendsLede([Object.assign({}, Q[0], { yoy_total: 31 }), ...Q.slice(1)]).head,
  'Revenue is averaging ₹11.25 Cr a day this quarter, 31% more than a year ago.');
check('a fall is a fall', M.trendsLede([Object.assign({}, Q[0], { yoy_total: -12 }), ...Q.slice(1)]).head,
  'Revenue is averaging ₹11.25 Cr a day this quarter, 12% less than a year ago.');
check('last year label', M.lastYear('Q1 FY27'), 'Q1 FY26');

// Rolling futures/options averages for the Trends chart
const rows = [1, 2, 3, 4].map(i => ({ date: `2026-09-0${i}`, fut: i, opt: 10 * i }));
check('rolling 2-session split', M.rollingSplit(rows, 2).map(r => r && [r.fut, r.opt]), [null, [1.5, 15], [2.5, 25], [3.5, 35]]);

// Seasonality
const QD = [['Monday', 10.82, 9.35, 116], ['Tuesday', 11.4, 10.1, 101], ['Wednesday', 11.1, 10.0, 118], ['Thursday', 12.3, 10.6, 131], ['Friday', 10.6, 10.3, 96]]
  .map(([day, cur, prev, yoy]) => ({ day, cur_q: 'Q2 FY27', prev_q: 'Q1 FY27', yoy_q: 'Q2 FY26', cur_total: cur, prev_total: prev, yoy_total_pct: yoy }));
const DW = [['Monday', 11.37], ['Tuesday', 12.1], ['Wednesday', 12.0], ['Thursday', 13.4], ['Friday', 12.2]].map(([day, v]) => ({ day, avg10_total: v }));
const se = M.seasonLede(QD, DW);
check('busiest and quietest weekday', se.head, 'Thursdays have been the busiest day in Q2 FY27, averaging ₹12.30 Cr, 16% more than Fridays.');
check('10-week leader and year-on-year range', se.deck, 'Thursdays have also led over the last 10 weeks, at ₹13.40 Cr. Every weekday is above Q2 FY26, by 96% to 131%.');
const DW2 = DW.map(r => (r.day === 'Tuesday' ? Object.assign({}, r, { avg10_total: 14 }) : r));
check('a different 10-week leader is named as such', M.seasonLede(QD, DW2).deck.split('.')[0], 'Over the last 10 weeks Tuesdays have led instead, at ₹14');
const flat = QD.map(r => Object.assign({}, r, { cur_total: 11 + (r.day === 'Monday' ? 0.2 : 0) }));
check('an even week is called even, not ranked', M.seasonLede(flat, DW).head, 'Revenue has been spread evenly across the week in Q2 FY27: every weekday averaged between ₹11.00 and ₹11.20 Cr.');

// Commodities
const SM = [
  { commodity: 'CRUDEOIL', last_day: 8.5, avg_5d: 5.63, avg_45d: 5.46, yoy_pct: 97 },
  { commodity: 'GOLD', last_day: 3.2, avg_5d: 4.01, avg_45d: 3.1, yoy_pct: 250 },
  { commodity: 'SILVER', last_day: 2.0, avg_5d: 2.45, avg_45d: 1.6, yoy_pct: 180 },
  { commodity: 'NATURALGAS', last_day: 1.8, avg_5d: 2.45, avg_45d: 1.5, yoy_pct: 40 },
  { commodity: 'COPPER', last_day: 0.2, avg_5d: 0.26, avg_45d: 0.25, yoy_pct: 300 },
  { commodity: 'OTHERS', last_day: 0.1, avg_5d: 0.09, avg_45d: 0.08, yoy_pct: 10 },
  { commodity: 'TOTAL', last_day: 15.8, avg_5d: 14.9, avg_45d: 11.99, yoy_pct: 110 },
];
const c = M.cmdLede(SM);
check('biggest commodity by the last 45 days', c.head, 'Crude oil brings in nearly half of MCX’s revenue: ₹5.46 Cr a day over the last 45 days.');
check('fastest grower ignores tiny commodities; biggest recent shift', c.deck,
  'Gold is growing fastest this year, 3.5 times its level a year ago. Over the last five days natural gas ran 63% above its 45-day average.');
check('names', ['CRUDEOIL', 'NATURALGAS', 'ZINC', 'SILVER100'].map(M.cname), ['Crude oil', 'Natural gas', 'Zinc', 'Silver 100']);

// Within the month: fixture from /api/exchange_dashboard month_profile, 9 Dec 2026
const row = (bucket, mean, lo, hi) => ({ bucket, n_days: 25, n_months: 25, mean, lo, hi, median: mean });
const MP = {
  since: '2024-09-03', to: '2026-11-30', months: 27, sessions: 535,
  cal: [row('1-5', 0.9585, 0.8807, 1.0363), row('6-10', 1.0062, 0.9338, 1.0785), row('11-15', 1.0819, 1.0285, 1.1353),
        row('16-20', 0.957, 0.9167, 0.9972), row('21-25', 1.0077, 0.9446, 1.0707), row('26-end', 0.9658, 0.9002, 1.0315)],
  expiry: [row('E-5', 1.0261, 0.9349, 1.1173), row('E-4', 0.987, 0.9225, 1.0514), row('E-3', 1.0823, 1.0108, 1.1537),
           row('E-2', 1.1063, 1.0188, 1.1939), row('E-1', 1.1097, 1.0218, 1.1977), row('E0', 1.0428, 0.9691, 1.1164),
           row('E+1', 0.8799, 0.8115, 0.9484), row('E+2', 0.905, 0.8568, 0.9532), row('E+3', 0.9672, 0.8979, 1.0365)],
  today: '2026-12-09', today_cal: '6-10', today_expiry: 'E-5', next_expiry: '2026-12-16',
  window: [['E-5', '2026-12-09'], ['E-4', '2026-12-10'], ['E-3', '2026-12-11'], ['E-2', '2026-12-14'], ['E-1', '2026-12-15'],
           ['E0', '2026-12-16'], ['E+1', '2026-12-17'], ['E+2', '2026-12-18'], ['E+3', '2026-12-21']].map(([bucket, date]) => ({ bucket, date })),
};
const mm = M.monthModel(MP, 14.41);
check('month head: busy before the expiry, quiet after', mm.head,
  'Revenue runs highest in the sessions just before crude oil options expire, and lowest just after.');
check('month stats: busy and quiet stretches in % and ₹ Cr, next expiry and where today is', mm.stats, [
  { label: 'Busiest: the 3 sessions before expiry', value: '+8% to +11%', sub: 'About ₹1.2–1.6 Cr more a session than a ₹14.41 Cr average day', tone: 'up' },
  { label: 'Quietest: the 2 sessions after expiry', value: '−9% to −12%', sub: 'About ₹1.4–1.7 Cr less a session than a ₹14.41 Cr average day', tone: 'down' },
  { label: 'Next crude oil options expiry', value: 'Wed 16 Dec', sub: '5 sessions away. The busy stretch starts Fri 11 Dec.' }]);
check('month: the same pattern by date', mm.calNote,
  'Crude oil options expire mid-month, so by date days 11–15 are the busiest (+8%) and days 16–20 the quietest (−4%).');
const inBusy = M.monthModel(Object.assign({}, MP, { today: '2026-12-14', today_expiry: 'E-2' }), 14.41).stats[2];
check('today inside the busy stretch', inBusy.sub, '2 sessions away. Today is in the busy stretch.');
const after = M.monthModel(Object.assign({}, MP, { today: '2026-12-17', today_expiry: 'E+1', next_expiry: '2027-01-15' }), 14.41).stats[2];
check('today just after the expiry', after, { label: 'Next crude oil options expiry', value: 'Fri 15 Jan',
  sub: 'Today is the session after the 16 Dec expiry, usually one of the quietest sessions of the month.' });
const flatMP = Object.assign({}, MP, { expiry: MP.expiry.map(r => row(r.bucket, 1.0, 0.95, 1.05)) });
check('no clear peak: called fairly even', M.monthModel(flatMP, 14.41).head,
  'Revenue is fairly even through the month: no part of it stands clearly apart from the average session.');
check('too few rows: no model', M.monthModel({ cal: [], expiry: [] }, 14.41), null);

// Last 20 sessions: weeks split on Monday, not on gaps; special sessions out of the average
const LS = [
  { date: '2026-11-05', fut: 3, opt: 9, total: 12 },          // Thu
  { date: '2026-11-06', fut: 3, opt: 11, total: 14 },         // Fri
  { date: '2026-11-08', fut: 0.1, opt: 0.25, total: 0.35, special: 'Muhurat trading (Diwali, Sunday)' },  // Sun: still the week of Mon 2 Nov
  { date: '2026-11-09', fut: 2, opt: 8, total: 10 },          // Mon
  { date: '2026-11-11', fut: 4, opt: 12, total: 16 },         // Wed, after a Tuesday holiday: same week
];
const ls = M.lastSessions(LS, 20);
check('new week flags (Monday-based; a holiday gap does not split a week)', ls.rows.map(r => r.newWeek), [false, false, false, true, false]);
check('average leaves out the special session', ls.avg, 13);
check('busiest / quietest skip the special session', [ls.hi.date, ls.lo.date], ['2026-11-11', '2026-11-09']);
check('last-sessions lede', ls.head, 'Over the last 4 sessions revenue averaged ₹13.00 Cr a session. The busiest was Wed 11 Nov at ₹16.00 Cr, '
  + 'the quietest Mon 9 Nov at ₹10.00 Cr; the latest, Wed 11 Nov, was ₹16.00 Cr, 23% above that average.');
check('keeps only the last n', M.lastSessions(LS, 2).rows.map(r => r.date), ['2026-11-09', '2026-11-11']);
check('no sessions: no model', M.lastSessions([], 20), null);

// Signal pills: text label always present, one scale
check('STRONG_BUY reads as activity, not a trade', M.signalPill('STRONG_BUY'), '<span class="pill pill--strong-up"><span aria-hidden="true">▲▲</span>Much busier</span>');
check('BUY / SELL / STRONG_SELL read as activity', ['BUY', 'SELL', 'STRONG_SELL'].map(M.signalPill),
  ['<span class="pill pill--up"><span aria-hidden="true">▲</span>Busier</span>', '<span class="pill pill--down"><span aria-hidden="true">▼</span>Quieter</span>',
   '<span class="pill pill--strong-down"><span aria-hidden="true">▼▼</span>Much quieter</span>']);
check('no commodity pill says buy or sell', ['STRONG_BUY', 'BUY', 'NEUTRAL', 'SELL', 'STRONG_SELL'].some(k => /buy|sell/i.test(M.signalPill(k))), false);
check('neutral pill', M.signalPill('NEUTRAL'), '<span class="pill">Usual</span>');
check('unknown is no data', M.signalPill(undefined), '<span class="pill pill--none">No data</span>');

// ?fields=page: the daily series comes by column; expandDaily gives back the full payload's rows
const rowsFull = [{ date: '2026-11-06', fut: 2.5112, opt: 9.0034, total: 11.5146 },
  { date: '2026-11-08', fut: 0.1, opt: 0.25, total: 0.35, special: 'Muhurat trading (Diwali, Sunday)' },
  { date: '2026-11-09', fut: 2.4, opt: 8.7, total: 11.1 }];
const colsOf = rs => ({ date: rs.map(r => r.date), fut: rs.map(r => r.fut), opt: rs.map(r => r.opt), total: rs.map(r => r.total),
  special: Object.fromEntries(rs.filter(r => r.special).map(r => [r.date, r.special])) });
check('expandDaily rebuilds the rows, special label included', M.expandDaily(colsOf(rowsFull)), rowsFull);
check('expandDaily of nothing is no rows', M.expandDaily(undefined), []);
check('lastSessions reads the same from rebuilt rows', M.lastSessions(M.expandDaily(colsOf(rowsFull)), 20), M.lastSessions(rowsFull, 20));

// Commodities: one 2Y read, sliced per chip exactly as the server's ?range= did (its last N sessions)
const two = Array.from({ length: 540 }, (_, i) => ({ date: `d${i}`, total: i }));
const serverRange = { '30D': 30, '60D': 60, 'Q': 63, '1Y': 252, '2Y': 504 };
const server2Y = two.slice(-504);
check('each chip slices the 2Y payload to the server\'s own range',
  Object.keys(serverRange).map(k => JSON.stringify(M.cmdTrendRows(server2Y, k)) === JSON.stringify(two.slice(-serverRange[k]))),
  [true, true, true, true, true]);
check('an unknown chip falls back to 60 sessions, like the server', M.cmdTrendRows(server2Y, 'Max').length, 60);
check('fewer sessions than the chip: all of them', M.cmdTrendRows(two.slice(0, 40), '60D').length, 40);

// Trends › Month: the API's last monthly row is the 6-month average (is_average, no year / month)
const MON = [
  { year: 2026, month: 12, trading_days: 6, avg_total: 14.1 },
  { year: 2026, month: 11, trading_days: 20, avg_total: 13.2 },
  ...Array.from({ length: 12 }, (_, i) => ({ year: 2025 - Math.floor(i / 12), month: 12 - (i % 12), trading_days: 21, avg_total: 10 })),
  { label: 'Avg Of Last 6 Months', is_average: true, trading_days: 118, avg_total: 12.5 },
];
const mr = M.monthlyRows(MON);
check('average row is labelled, not "undefined undefined"', M.monthLabel(MON[MON.length - 1]), 'Average of the last 6 months');
check('month rows keep their month label', M.monthLabel(MON[0]), 'Dec 2026');
check('average split off the months', [mr.months.length, mr.avg.trading_days], [14, 118]);
check('months stay newest first: row 0 is the "to date" month', mr.months[0].month, 12);
check('no month row is the average (12-row cap counts months only)', mr.months.some(r => r.is_average || r.year === undefined), false);
check('no average row: none shown', M.monthlyRows(MON.slice(0, 3)).avg, null);
check('no monthly data', M.monthlyRows(undefined), { months: [], avg: null });

console.log(failed ? `\n${failed} FAILED` : '\nAll Revenue model tests passed.');
process.exit(failed ? 1 : 0);
