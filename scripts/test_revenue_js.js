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

// Revenue: the four questions
{
  const qs = (cur, next, days = 57, more = {}) => [
    Object.assign({ quarter: 'Q3 FY27', trading_days: days, avg_total: 13.97, qoq_total: 24, yoy_total: 45 }, more),
    { quarter: 'Q2 FY27', trading_days: 66, avg_total: 11.23, qoq_total: 11, yoy_total: 117 }, { quarter: 'Q1 FY27', trading_days: 64, avg_total: 10.09, qoq_total: -21, yoy_total: 92 },
    { quarter: 'Q4 FY26', trading_days: 63, avg_total: next, qoq_total: 33, yoy_total: 224 }, { quarter: 'Q3 FY26', trading_days: 63, avg_total: cur, qoq_total: 86, yoy_total: 129 },
    { quarter: 'Q2 FY26', trading_days: 65, avg_total: 5.18, qoq_total: -1, yoy_total: 37 }];
  const LIVE = qs(9.62, 12.76), g = M.growthOf(LIVE);
  check('growth: 21 Dec 2026', [g.q, g.avg, g.answer, g.prev, g.qoq], ['Q3 FY27', 13.97, '45% above a year ago', 'Q2 FY27', 24]);
  check('growth: wording', [100, 99.6, 0.4, -0.4, -12].map(v => M.growthOf(qs(9, 9, 57, { yoy_total: v })).answer), ['2.0 times a year ago', '100% above a year ago', 'Level with a year ago', 'Level with a year ago', '12% below a year ago']);
  check('growth: under 5 sessions in, the quarter before', [M.growthOf(qs(9, 9, 4)).q, M.growthOf(qs(9, 9, 5)).q], ['Q2 FY27', 'Q3 FY27']);
  check('growth: no data', [M.growthOf([]), M.growthOf(undefined), M.growthOf([{ quarter: 'Q1 FY20', trading_days: 60, avg_total: 1 }])], [null, null, null]);
  check('next quarter', ['Q3 FY27', 'Q4 FY27', 'Q4 FY09'].map(M.nextQuarter), ['Q4 FY27', 'Q1 FY28', 'Q1 FY10']);

  // n flat days at `a`, then 20 at `b`, then 10 at `c`
  const day = (i, total, o) => Object.assign({ date: new Date(Date.UTC(2026, 0, 1 + i)).toISOString().slice(0, 10), fut: 0, opt: total, total }, o);
  const run = (a, b, c) => [...Array(70).fill(a), ...Array(20).fill(b), ...Array(10).fill(c)].map((v, i) => day(i, v));
  const p = M.paceOf(run(10, 20, 14), 1.9);
  check('pace: averages by hand', [p.a10, +p.a45.toFixed(4), +p.gap.toFixed(2), p.key, p.answer], [14, +((15 * 10 + 20 * 20 + 10 * 14) / 45).toFixed(4), -8.7, 'COOLING', 'Yes, but cooling']);
  check('pace: the four answers', [run(10, 20, 25), run(10, 20, 14), run(20, 10, 15), run(20, 10, 9)].map(r => M.paceOf(r).answer), ['Yes', 'Yes, but cooling', 'No, but picking up', 'No']);
  const sp = run(10, 20, 14); sp.splice(95, 0, day(500, 0.35, { special: 'Muhurat' }));
  check('pace: a special session is left out', [M.paceOf(sp).a10, M.paceOf(sp).a45], [p.a10, p.a45]);
  check('pace: needs 65 sessions', [M.paceOf(run(10, 20, 14).slice(0, 64)), M.paceOf([]), M.paceOf(run(10, 20, 14).slice(0, 65)) !== null], [null, null, true]);
  const cal = (gap, c) => M.calendarText({ gap, calendar: c });
  check('calendar: 21 Dec 2026', cal(-14.2, 1.9), 'The calendar does not explain it: at this point in the month, revenue usually runs about 2% above the 45-day average.');
  check('calendar: a third is part of it, two thirds most of it', [[-9, -2.9], [-9, -3], [-9, -5.9], [-9, -6], [9, 6]].map(x => cal(...x).split(':')[0]), ['The calendar does not explain it', 'The calendar explains part of it', 'The calendar explains part of it', 'The calendar explains most of it', 'The calendar explains most of it']);
  check('calendar: silent under a 5% gap, or without the pattern', [cal(-4.9, 2), cal(5, 0) !== '', cal(-14, null), M.calendarText(null)], ['', true, '', '']);

  const G = [{ key: 'GOLD', label: 'Gold' }], per = (key, label, sessions, adr) => ({ key, label, sessions, adr, partial: true, g: { GOLD: { fut: 1, opt: adr - 1 } } });
  const br = (vol, price, fut, sessions = 57) => ({ groups: G, grains: { quarter: { periods: [per('b', 'Q3 FY26', 63, 9.62), per('a0', 'Q2 FY26', 65, 5.2), per('c', 'Q2 FY27', 66, 11.2), per('d', 'Q3 FY27', sessions, 13.97)],
    yoy: [{ key: 'd', vs: 'b', base: Object.assign(per('b', 'Q3 FY26', 57, 9.27), { like_for_like: true }), b: { total: vol + price + fut, vol, price, fut, g: { GOLD: { vol, price, fut, total: vol + price + fut } } } },
      { key: 'c', vs: 'a0', b: { total: 6, vol: 6, price: 0, fut: 0, g: { GOLD: { vol: 6, price: 0, fut: 0, total: 6 } } } }] } } });
  const d = M.driveOf(br(7.58, -2.0, -0.86));
  check('drive: 21 Dec 2026, like for like', [d.answer, d.top.k, d.rest.map(x => x.k), d.then.adr, d.then.sessions], ['More trading', 'vol', ['price', 'fut'], 9.27, 57]);
  check('drive: every single cause', [[1, 0, 0], [0, 1, 0], [0, 0, 1], [-1, 0, 0], [0, -1, 0], [0, 0, -1]].map(x => M.driveOf(br(...x)).answer), ['More trading', 'Richer premium', 'Futures', 'Less trading', 'Thinner premium', 'Futures']);
  check('drive: over half the largest, same direction, names both', [M.driveOf(br(1, 0.51, 0)).answer, M.driveOf(br(1, 0.5, 0)).answer, M.driveOf(br(1, -0.8, 0)).answer], ['Trading and premium', 'More trading', 'More trading']);
  check('drive: names a cause in the direction of the change, not the largest against it', [M.driveOf(br(-2, 1.5, 1.4)).answer, M.driveOf(br(-2, 1.5, 1.4)).up], ['Premium and futures', true]);
  check('drive: under ₹0.10 Cr a day is little change', [M.driveOf(br(3, -2.95, 0)).answer, M.driveOf(br(0.11, 0, 0)).answer], ['Little change', 'More trading']);
  check('drive: a quarter under 5 sessions old gives way to the one before', [M.driveOf(br(1, 0, 0, 4)).now.label, M.driveOf(br(1, 0, 0, 5)).now.label], ['Q2 FY27', 'Q3 FY27']);
  check('drive: no data', [M.driveOf(null), M.driveOf({ groups: G, grains: { quarter: { periods: [], yoy: [] } } })], [null, null]);

  const b = M.baseOf(LIVE, { a45: 14.62, a10: 12.54 });
  check('comparison: 21 Dec 2026', [b.answer, b.rows.map(r => [r.q, r.vs, r.base, Math.round(r.at45), Math.round(r.at10)])], ['Yes, next quarter', [['Q4 FY27', 'Q4 FY26', 12.76, 15, -2], ['Q1 FY28', 'Q1 FY27', 10.09, 45, 24], ['Q2 FY28', 'Q2 FY27', 11.23, 30, 12]]]);
  check('comparison: 5% either way is about the same', [10.5, 10.51, 9.5, 9.49].map(v => M.baseOf(qs(10, v), null).key), ['SAME', 'HARDER', 'SAME', 'EASIER']);
  const y = M.baseOf(qs(9.62, 12.76, 3), null);
  check('comparison: in a new quarter\'s first days, speaks about that quarter', [y.cur.q, y.next.q, y.next.vs, y.key], ['Q2 FY27', 'Q3 FY27', 'Q3 FY26', 'HARDER']);
  check('comparison: a quarter still trading is never a base', y.rows.every(r => r.vs !== 'Q3 FY27'), true);
  check('comparison: no data', [M.baseOf([], null), M.baseOf(LIVE.slice(0, 2), null)], [null, null]);

  const head = (yoy, key, base) => M.trendsHead(M.growthOf(qs(9.62, 12.76, 57, { yoy_total: yoy })), key && { key, a10: 12.54, a45: 14.62, gap: -14.2 }, base).head;
  check('headline: 21 Dec 2026', M.trendsHead(g, { key: 'COOLING', a10: 12.54, a45: 14.62, gap: -14.2 }, b), { head: 'MCX’s revenue is 45% above a year ago, but the last 10 days have cooled.',
    deck: 'This quarter is averaging ₹13.97 Cr a day, 24% above Q2 FY27. The last 10 trading days averaged ₹12.54 Cr, 14% below the 45-day average of ₹14.62 Cr. Q4 FY27 will be measured against a higher ₹12.76 Cr.' });
  const K = ['RISING', 'COOLING', 'RECOVERING', 'FALLING'];
  check('headline: up on the year', K.map(k => head(45, k).slice(37)), [' and still growing.', ', but the last 10 days have cooled.', ', and a recent fall is easing.', ', but its trend is falling.']);
  check('headline: down on the year', K.map(k => head(-10, k).slice(37)), [', but its trend is rising.', ', and a recent rise has cooled.', ', but the last 10 days have picked up.', ' and still falling.']);
  check('headline: level on the year, and no trend yet', [head(0, 'FALLING'), head(45, null)], ['MCX’s revenue is level with a year ago and its trend is falling.', 'MCX’s revenue is 45% above a year ago.']);
  check('headline: nothing to say', M.trendsHead(null, p, b), null);

  const prof = { today: '2026-12-22', next_expiry: '2027-01-15', expiry: [{ bucket: 'E-2', mean: 1.08, lo: 1.01 }, { bucket: 'E-1', mean: 1.11, lo: 1.02 }, { bucket: 'E0', mean: 1.04, lo: 0.97 }], window: [{ bucket: 'E-2', date: '2027-01-13' }, { bucket: 'E-1', date: '2027-01-14' }, { bucket: 'E0', date: '2027-01-15' }] };
  const lv = M.trendsLevels(p, prof);
  check('levels', lv.map(x => [x.what, x.now]), [['The cooling ends', '₹1.33 Cr a day short'], ['Revenue trend turns down', `Rising for ${p.days} trading days`], ['Next busy stretch', '13 Jan to 14 Jan']]);
  check('levels: the trend row is Signals\' own wording', lv[1].level, MCX.trend.turnText(p.turns));
  check('levels: turn dates', [MCX.trend.turnText({ a10: 11, a45: 23 }), MCX.trend.turnText({ a10: null, a45: 23 }), MCX.trend.turnText({ a10: null, a45: null })],
    ['About 11 trading days at the 10-day pace, about 23 at the 45-day pace', 'Not within 60 trading days at the 10-day pace, about 23 at the 45-day pace', 'Not within 60 trading days at either pace']);
  check('levels: inside the stretch, only the days left', M.trendsLevels(null, Object.assign({}, prof, { today: '2027-01-14' })).map(x => x.now), ['14 Jan']);
  check('levels: nothing without data', M.trendsLevels(null, null), []);
}

// Commodities: the four questions
{
  const KEYS = ['CRUDEOIL', 'GOLD', 'SILVER', 'OTHERS'];
  // 65 sessions; `late` is added to the last 20 days, so a 45-day average moves by 20/45 of it
  const days = (late, n = 65) => Array.from({ length: n }, (_, i) => {
    const o = { date: `d${i}`, CRUDEOIL: 5, GOLD: 3, SILVER: 2, OTHERS: 0.1 };
    if (i >= n - 20) Object.keys(late).forEach(k => { o[k] += late[k]; });
    o.total = KEYS.reduce((a, k) => a + o[k], 0);
    return o;
  });
  const ch = (late, n) => M.changeOf(days(late, n), KEYS), by = v => v * 45 / 20;
  const a = ch({ GOLD: by(1), CRUDEOIL: by(-0.6) });
  check('change: the 45-day average against the one 20 sessions earlier', a.rows.map(r => [r.k, +r.before.toFixed(3), +r.chg.toFixed(3)]), [['GOLD', 3, 1], ['CRUDEOIL', 5, -0.6], ['SILVER', 2, 0], ['OTHERS', 0.1, 0]]);
  check('change: total', [+a.total.before.toFixed(2), +a.total.chg.toFixed(2)], [10.1, 0.4]);
  check('change: names the largest rise and the largest fall', [a.answer, a.up.k, a.down.k], ['Gold up, crude oil down', 'GOLD', 'CRUDEOIL']);
  check('change: ₹0.10 Cr a day counts, just under it does not', [ch({ GOLD: by(0.1001) }).answer, ch({ GOLD: by(0.0999) }).answer, ch({ GOLD: by(-0.1001) }).answer], ['Gold up', 'Little change', 'Gold down']);
  check('change: the "Others" bucket is never named', ch({ OTHERS: by(2) }).answer, 'Little change');
  check('change: needs 65 sessions', [ch({}, 64), M.changeOf(undefined, KEYS)], [null, null]);

  const sp = (t, p) => M.splitOf({ total: { trading_cr: t, premium_cr: p } });
  check('split: 21 Dec 2026', [sp(-0.3693, 1.1272).answer, sp(-0.3693, 1.1272).say], ['Richer premium', 'The growth in options came from richer premium, not more trading.']);
  check('split: every single-sided answer', [sp(0.1, 1), sp(0.1, -1), sp(1, 0.1), sp(-1, 0.1)].map(x => x.answer), ['Richer premium', 'Thinner premium', 'More trading', 'Less trading']);
  check('split: exactly half the larger is still one-sided, over half is both', [sp(0.5, 1).key, sp(0.51, 1).key, sp(-0.5, 1).key, sp(-0.51, 1).key], ['RICHER', 'BOTH', 'RICHER', 'OFFSET']);
  check('split: both, up and down', [sp(0.8, 1).answer, sp(-0.8, -1).answer], ['Both, up', 'Both, down']);
  check('split: under ₹0.10 Cr a day either way is little change', [sp(0.09, -0.09).key, sp(0.1, 0).key], ['LITTLE', 'MORE']);
  // the sentence must agree with the direction of the whole change
  const grid = []; for (let t = -12; t <= 12; t++) for (let p = -12; p <= 12; p++) grid.push(sp(t / 10, p / 10));
  check('split: "growth" is only said of a rise and "fell" only of a fall', grid.filter(x => (/grew|growth/i.test(x.say) && x.change <= 0) || (/fell|fall /i.test(x.say) && x.change >= 0)).length, 0);
  check('split: no data', [M.splitOf(null), M.splitOf({})], [null, null]);

  const nse = (share, prev, qs, qp, gas) => M.nseOf({ last_date: '2026-12-21', windows: { '20d': { risk: { days: 20, mcx: 280, ceil: 10 }, table: [{ key: 'all', label: 'All underlyings', prem: { share, prev } }]
      .concat(gas ? [{ key: 'natgas', label: 'Natural gas', prem: { share: gas[0], prev: gas[1] } }, { key: 'copper', label: 'Copper', prem: { share: 0.5, prev: 0 } }] : []) },
    qtd: { prev_label: 'Q2 FY27', table: [{ key: 'all', prem: { share: qs, prev: qp } }] } } });
  check('NSE: one point over 20 sessions is a move', [[0.051, 0.041], [0.0509, 0.041], [0.031, 0.041], [0.0311, 0.041]].map(x => nse(x[0], x[1], 0.04, 0.04).key), ['RISING', 'HOLDING', 'FALLING', 'HOLDING']);
  check('NSE: level lately but a point up on last quarter says both', [nse(0.0411, 0.0409, 0.0413, 0.028).answer, nse(0.0411, 0.0409, 0.03, 0.0413).answer, nse(0.0411, 0.0409, 0.041, 0.0405).answer],
    ['Yes, but level lately', 'No, and level lately', 'Holding']);
  check('NSE: a 20-session move wins over the quarter', nse(0.02, 0.04, 0.0413, 0.028).answer, 'No, falling');
  check('NSE: last quarter, and its volume at MCX’s fees', [nse(0.04, 0.04, 0.04, 0.028).lastQ, nse(0.04, 0.04, 0.04, 0.028).risk.cr], [{ share: 0.028, label: 'Q2' }, 0.5]);
  check('NSE: no earlier period', [nse(0.04, null, null, null).answer, nse(0.04, null, null, null).lastQ], ['No earlier period', null]);
  check('NSE: no data', [M.nseOf(null), M.nseOf({ windows: {} }), nse(null, 0.04, 0.04, 0.04)], [null, null, null]);

  const H = (late, s, n) => M.cmdHead(ch(late), s, n);
  check('headline: 21 Dec 2026’s case', H({ GOLD: by(1.04), CRUDEOIL: by(-0.65) }, sp(-0.37, 1.13), nse(0.0411, 0.0409, 0.0413, 0.028)),
    { head: 'Gold has lifted MCX’s daily revenue while crude oil has slipped.', deck: 'The last 45 trading days averaged ₹10.49 Cr a day, ₹0.39 Cr more than 20 trading days ago. The growth in options came from richer premium, not more trading.' });
  check('headline: every other case', [{ GOLD: by(0.5), CRUDEOIL: by(-1) }, { GOLD: by(0.5), CRUDEOIL: by(-0.5) }, { GOLD: by(1) }, { GOLD: by(-1) }, { GOLD: by(0.09), SILVER: by(0.09) }, { GOLD: by(-0.09), SILVER: by(-0.09) }, {}].map(x => H(x).head), [
    'Crude oil has pulled MCX’s daily revenue down, though gold has grown.', 'MCX’s daily revenue is level: a rise in gold has offset a fall in crude oil.', 'Gold has lifted MCX’s daily revenue.',
    'Gold has pulled MCX’s daily revenue down.', 'MCX’s daily revenue is up a little, with no single commodity behind it.', 'MCX’s daily revenue is down a little, with no single commodity behind it.', 'MCX’s revenue has barely changed in any commodity.']);
  check('headline: NSE joins only when it moves', [/NSE/.test(H({}, null, nse(0.06, 0.04, 0.05, 0.05)).deck), /NSE/.test(H({}, null, nse(0.041, 0.04, 0.05, 0.05)).deck), H({}).deck], [true, false, 'The last 45 trading days averaged ₹10.10 Cr a day, level with 20 trading days ago.']);
  check('headline: no revenue data', M.cmdHead(null), null);

  const W = (n, b, s) => ({ now: { expiries: n, special: s || [] }, before: { expiries: b, special: [] }, next_expiries: { CRUDEOIL: '2027-01-15', GOLD: '2026-12-31', SILVER: null } });
  check('notes: equal expiries and no special session say nothing', M.windowNotes(W({ GOLD: 2 }, { GOLD: 2 })), []);
  check('notes: unequal expiries are named', M.windowNotes(W({ GOLD: 1, CRUDEOIL: 2 }, { GOLD: 2, CRUDEOIL: 2 }))[0].includes('(gold 1 against 2)'), true);
  check('notes: a special session is named', M.windowNotes(W({}, {}, ['2026-11-08']))[0].startsWith('These averages count the short special session on 8 Nov;'), true);
  check('notes: no data', M.windowNotes(null), []);

  const wh = M.whereOf(SM), lv = M.cmdLevels(wh, nse(0.0411, 0.0409, 0.0413, 0.028, [0.0439, 0.0240]), W({}, {}));
  check('where: shares of 45-day revenue, without Others', [wh.rows.map(x => x.k), +wh.rows[0].share.toFixed(3)], [['CRUDEOIL', 'GOLD', 'SILVER', 'NATURALGAS', 'COPPER'], 0.455]);
  check('levels', lv.map(x => [x.what, x.now, x.level]), [
    ['NSE’s share of all options premium', '4.1%, was 4.1%', 'Rising from 5.1%, 1 point above the 20 sessions before'],
    ['NSE’s share in natural gas', '4.4%, was 2.4%', 'Up 2.0 points: past the 1-point mark'],
    ['Gold overtakes crude oil', '₹2.36 Cr a day behind', 'When their 45-day averages cross'],
    ['Next options expiries', 'Gold 31 Dec, crude oil 15 Jan', lv[3].level]]);
  check('levels: a missing feed leaves its rows out', [M.cmdLevels(wh, null, null).map(x => x.what), M.cmdLevels(null, null, null)], [['Gold overtakes crude oil'], []]);
  const words = grid.map(x => x.answer + x.say).concat(lv.map(x => x.what + x.level)).join(' ');
  check('nothing here says buy or sell', /\b(buy|sell|bullish|bearish)\b/i.test(words), false);
}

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
