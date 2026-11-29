#!/usr/bin/env node
/* Unit tests for the Signals pages' wording and calculations (MCX.signalsModel in assets/js/signals.js).
   Fixtures: /api/models?view=momentum and /api/models on 29 Sep 2026 (data through 28 Sep).
   Run:  node scripts/test_signals_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'signals.js']) {
  const file = path.join(__dirname, '..', 'assets', 'js', f);   // our own sources, run in this context
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.signalsModel;

let failed = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`));
  if (!ok) failed++;
}
const r2 = v => Math.round(v * 100) / 100;

// ── Weights are the ones in lib/cron_models.py ─────────────────────────────
const src = fs.readFileSync(path.join(__dirname, '..', 'lib', 'cron_models.py'), 'utf8');
check('cron_models.py still blends ECM 0.30 and MF 0.70', [/W_ECM\s*=\s*0\.30/.test(src), /W_MF\s*=\s*0\.70/.test(src)], [true, true]);
check('cron_models.py still weights revenue 3/7 and turnover 4/7', [/W_REV\s*=\s*3\s*\/\s*7/.test(src), /W_TURN\s*=\s*4\s*\/\s*7/.test(src)], [true, true]);
check('so the page shows revenue 30%, turnover 40%, price gap 30%', [r2(M.W.rev * 100), r2(M.W.turn * 100), r2(M.W.ecm * 100)], [30, 40, 30]);
const momSrc = fs.readFileSync(path.join(__dirname, '..', 'lib', 'cron_momentum.py'), 'utf8');
check('cron_momentum.py thresholds match the page (1.05 / 0.95)',
  [/REGIME_HOT_THRESHOLD\s*=\s*1\.05/.test(momSrc), /REGIME_COLD_THRESHOLD\s*=\s*0\.95/.test(momSrc), M.HOT, M.COLD], [true, true, 1.05, 0.95]);

// ── Momentum ───────────────────────────────────────────────────────────────
const snap = { date: '2026-09-28', close_price: 3263.5, fno_rev_cr: 14.5299, regime: 'HOT', ratio_10d_45d: 1.2113, ma10_rev_cr: 14.5181,
               ma45_rev_cr: 11.9856, adr_signal: 'NEUTRAL', adr_ratio: 1.3713, price_mom_5d: 0.017, composite_signal: 'STRONG_BUY' };
const c = M.cushion(snap);
check('hot: the 10-day can fall ₹1.93 Cr to ₹12.58 Cr (13%) before it cools', [c.to, r2(c.gap), r2(c.level), Math.round(c.pct)], ['cool', 1.93, 12.58, 13]);
check('cold: gap to warm', (x => [x.to, r2(x.level), r2(x.gap)])(M.cushion({ regime: 'COLD', ma10_rev_cr: 10, ma45_rev_cr: 12 })), ['warm', 11.4, 1.4]);
check('neutral: the nearer boundary', (x => [x.to, r2(x.level), r2(x.other)])(M.cushion({ regime: 'NEUTRAL', ma10_rev_cr: 12.4, ma45_rev_cr: 12 })), ['hot', 12.6, 11.4]);
check('no cushion without averages', M.cushion({ regime: 'HOT', ma10_rev_cr: null, ma45_rev_cr: 12 }), null);

const days = (regimes, closes) => regimes.map((g, i) => ({ date: `2026-08-${String(i + 1).padStart(2, '0')}`, regime: g, close_price: closes[i],
  composite_signal: g === 'HOT' ? 'STRONG_BUY' : g === 'COLD' ? 'SELL' : 'HOLD' }));
const rows = days(['COLD', 'NEUTRAL', 'NEUTRAL', 'HOT', 'HOT', 'HOT'], [100, 101, 102, 110, 112, 121]);
check('streak: three hot days from 4 Aug', M.streak(rows, 'regime'), { value: 'HOT', n: 3, start: '2026-08-04', startIdx: 3, capped: false });
check('streak that fills the history is capped', M.streak(days(['HOT', 'HOT'], [1, 2]), 'regime').capped, true);

const l = M.momLede(Object.assign({}, snap, { close_price: 121 }), M.streak(rows, 'regime'), rows);
check('momentum headline', l.head, 'Momentum reads strong buy: revenue has run hot for 3 trading days.');
check('momentum deck: ratio, cushion, price since the regime turned',
  l.deck, 'The 10-day average of ₹14.52 Cr is 1.21× the 45-day average of ₹11.99 Cr. At today’s 45-day average, it would have to fall below ₹12.58 Cr, a 13% drop, for the regime to cool. The share price is up 10.0% since the regime turned hot on 4 August.');
check('neutral headline says the neutral zone', M.momLede(Object.assign({}, snap, { regime: 'NEUTRAL', composite_signal: 'HOLD' }), { n: 2, capped: false, startIdx: 4 }, rows).head,
  'Momentum reads hold: revenue has been in the neutral zone for 2 trading days.');
check('a capped run says "more than"', M.momLede(snap, { n: 252, capped: true, startIdx: 0 }, rows).head, 'Momentum reads strong buy: revenue has run hot for more than 252 trading days.');
check('price overlay text', M.overlayText(snap), '5-day average daily move is 1.37× the 20-day; price +1.7% over 5 days');

const ch = M.changes(rows, 'composite_signal');
check('changes, most recent first', ch.map(x => [x.date, x.from, x.to]), [['2026-08-04', 'HOLD', 'STRONG_BUY'], ['2026-08-02', 'SELL', 'HOLD']]);
check('each run: length and price change to the next change (or to now)', ch.map(x => [x.days, r2(x.runPct), x.ongoing]), [[3, 10, true], [2, 8.91, false]]);

const fw = M.forward(days(Array(14).fill('HOT').map((g, i) => (i % 2 ? 'HOT' : 'COLD')), [100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 110, 90, 110, 90]),
                     'composite_signal', ['STRONG_BUY', 'SELL'], 10);
check('forward 10-day returns from the next day’s close, grouped by the day’s signal',
  fw.rows.map(x => [x.key, x.n, r2(x.avg), x.up]), [['STRONG_BUY', 1, 10, 100], ['SELL', 2, -10, 0]]);
check('all days row: the last 11 days have no outcome yet', [fw.all.n, r2(fw.all.avg)], [3, -3.33]);
const fw0 = M.forward(days(Array(14).fill('HOT').map((g, i) => (i % 2 ? 'HOT' : 'COLD')), [100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 110, 90, 110, 90]),
                      'composite_signal', ['STRONG_BUY', 'SELL'], 10, 'close_price', 0);
check('with no lag (same-day entry, not tradeable) the old figures come back', fw0.rows.map(x => [x.key, x.n, r2(x.avg)]), [['STRONG_BUY', 2, -10], ['SELL', 2, 10]]);
const priced = [100, 100, 100, 110].map((price, i) => ({ date: `2026-08-0${i + 1}`, ensemble_signal: 'BUY', price }));
check('model rows carry the price as "price"', (x => [x.all.n, r2(x.all.avg)])(M.forward(priced, 'ensemble_signal', ['BUY'], 2, 'price')), [1, 10]);

// ── Out-of-sample split and the study's trade rule ─────────────────────────
// Rows dated around the rules' cutoff (11 Mar 2026)
const seq = (sigs, closes, start = 5) => sigs.map((g, i) => {
  const d = new Date(Date.UTC(2026, 2, start + i)).toISOString().slice(0, 10);
  return { date: d, composite_signal: g, regime: g === 'SELL' ? 'COLD' : g === 'STRONG_BUY' ? 'HOT' : 'NEUTRAL', close_price: closes[i] };
});
check('rules cutoff is 11 Mar 2026', [M.MOM_RULES_FIXED, M.inStudy('2026-03-11'), M.afterRules('2026-03-12')], ['2026-03-11', true, true]);
// 5 Mar … 16 Mar; signals on 10 Mar (study) and 12 Mar (live); h = 2
const cut = seq(['HOLD', 'HOLD', 'HOLD', 'HOLD', 'HOLD', 'STRONG_BUY', 'HOLD', 'STRONG_BUY', 'HOLD', 'HOLD', 'HOLD', 'HOLD'], [100, 100, 100, 100, 100, 100, 100, 110, 121, 100, 110, 110]);
const fs1 = M.forward(cut, 'composite_signal', ['STRONG_BUY'], 2, 'close_price', 1, M.inStudy);
check('study side: a window that starts before the cutoff uses later prices (10 Mar → 11 Mar close to 13 Mar)', [fs1.rows[0].n, r2(fs1.rows[0].avg), fs1.last], [1, 21, '2026-03-11']);
const fl1 = M.forward(cut, 'composite_signal', ['STRONG_BUY'], 2, 'close_price', 1, M.afterRules);
check('live side: only signal days after the cutoff, first day 12 Mar', [fl1.rows[0].n, r2(fl1.rows[0].avg), fl1.first, fl1.all.n], [1, -9.09, '2026-03-12', 2]);
check('no filter: old first/last semantics kept', (x => [x.first, x.all.n])(M.forward(cut, 'composite_signal', ['STRONG_BUY'], 2)), ['2026-03-05', 9]);

// Trade rule: buy day i → enter close i+1; first Sell/Cold day j → exit close j+1
const tb = M.tradeBacktest(seq(['BUY', 'HOLD', 'HOLD', 'SELL', 'HOLD', 'HOLD'], [100, 100, 104, 108, 110, 90], 1));
check('enters the close after Buy, exits the close after Sell', tb.trades.map(t => [t.entry, t.exit, t.why, t.days, r2(t.ret)]), [['2026-03-02', '2026-03-05', 'sell', 3, 10]]);
check('buy-and-hold over the same span and time in market', [r2(tb.bh), r2(tb.inMarket), tb.from, tb.to], [-10, 75, '2026-03-02', '2026-03-06']);
const cold = M.tradeBacktest([{ date: '2026-04-01', composite_signal: 'STRONG_BUY', regime: 'HOT', close_price: 100 },
  { date: '2026-04-02', composite_signal: 'HOLD', regime: 'HOT', close_price: 100 },
  { date: '2026-04-03', composite_signal: 'WATCH', regime: 'COLD', close_price: 95 },
  { date: '2026-04-06', composite_signal: 'WATCH', regime: 'COLD', close_price: 90 }]);
check('a Cold day exits even when it reads Watch', cold.trades.map(t => [t.exit, t.why, r2(t.ret)]), [['2026-04-06', 'sell', -10]]);
const long = M.tradeBacktest(seq(['BUY'].concat(Array(19).fill('HOLD')), Array.from({ length: 20 }, (_, i) => 100 + i), 1));
check('15-day time stop', long.trades.map(t => [t.why, t.days, t.entry, t.exit]), [['time', 15, '2026-03-02', '2026-03-17']]);
check('a trade still open at the end is left out', M.tradeBacktest(seq(['BUY', 'HOLD', 'HOLD'], [100, 101, 102], 1)).n, 0);
const two = M.tradeBacktest(seq(['BUY', 'SELL', 'STRONG_BUY', 'SELL', 'HOLD'], [100, 110, 121, 110, 99], 1));
check('one position at a time; win rate, average, median, compounded',
  [two.n, two.win, r2(two.avg), r2(two.med), r2(two.compounded)], [2, 50, 0, 0, -1]);
check('keep limits entries to after the cutoff', M.tradeBacktest(cut.map(r => Object.assign({}, r, { composite_signal: r.composite_signal === 'HOLD' ? 'SELL' : r.composite_signal })), 1, M.afterRules).trades.map(t => t.entry), ['2026-03-13']);

// The caveat calls a breakdown only when Strong buy did no better than all days
const cv = M.momCaveat(cut, 2);
check('caveat: strong buy below all days after the cutoff → breakdown wording', [cv.broken, /has not held up out of sample/.test(cv.text), /Since the rules were set on 11 March 2026/.test(cv.text)], [true, true, true]);
const good = seq(['HOLD', 'HOLD', 'HOLD', 'HOLD', 'HOLD', 'HOLD', 'HOLD', 'STRONG_BUY', 'HOLD', 'HOLD', 'HOLD', 'HOLD', 'HOLD'], [100, 100, 100, 100, 100, 100, 100, 100, 100, 120, 120, 120, 120]);
const cg = M.momCaveat(good, 2);
check('caveat: strong buy above all days → neutral record, no breakdown claim', [cg.broken, /not held up/.test(cg.text)], [false, false]);
check('caveat: nothing to say without a strong-buy outcome', M.momCaveat(seq(['HOLD', 'HOLD', 'HOLD'], [1, 2, 3], 12), 2), null);

// ── Model ensemble ─────────────────────────────────────────────────────────
const es = { date: '2026-09-28', price: 3263.5, fair_value_base: 2940.65,
  ecm: { spread: 322.85, spread_pct: 10.98, z_score: -0.727, half_life_days: 34.7, signal: 'MILD_REVERT_UP' },
  multi_factor: { revenue_z: 1.131, turnover_z: 1.232, volume_z: -0.916, volatility_z: 0.843, composite_z: 1.189, signal: 'BUY' },
  ensemble: { score: 1.05, signal: 'BUY' }, position: { score: 0.525, conviction: 0.525, momentum: 1.05, velocity_1d: -0.026, conviction_2d_ma: 0.538 } };
const k = M.contributions(es);
check('contributions: revenue +0.34, turnover +0.49, price gap +0.22, total +1.05',
  [...k.parts.map(p => r2(p.value)), r2(k.total)], [0.34, 0.49, 0.22, 1.05]);
check('the parts add up to the stored score', Math.abs(k.total - es.ensemble.score) < 0.01, true);
const el = M.ensLede(es);
check('ensemble headline names the biggest part', el.head, 'The model ensemble reads buy, led by exchange turnover running well above its 60-day norm.');
check('ensemble deck', el.deck, 'The score of +1.05 adds three parts: revenue +0.34, turnover +0.49 and the price gap to fair value +0.22. It would read neutral below +0.5 and strong buy above +1.5.');
const weak = JSON.parse(JSON.stringify(es));
Object.assign(weak.multi_factor, { revenue_z: 0.2, turnover_z: -0.1 }); weak.ecm.z_score = 0.1; weak.ensemble = { score: 0.0, signal: 'NEUTRAL' };
check('no strong part', M.ensLede(weak).head, 'The model ensemble reads neutral, with no part pulling hard either way.');
check('price gap in the lead', M.ensLede(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: -3 }) })).head,
  'The model ensemble reads buy, led by the price’s gap to fair value sitting well below its 60-day norm.');
check('ECM paragraph', M.ecmText(es, 16.32),
  'The price, ₹3,263.5, is 11.0% above the data-driven fair value of ₹2,941. Over the last 60 days the gap has averaged +16.3%, so today it is 0.73 standard deviations below its norm. '
  + 'The model expects the gap to rise back toward its norm, which reads as room for the price to gain on fair value.');
check('ECM paragraph, gap above its norm', / expects the gap to fall back toward its norm, which reads as a drag /.test(M.ecmText(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: 1.2 }) }), 16.32)), true);
check('activity pill describes the multi-factor reading, not a second buy/sell call',
  ['STRONG_BUY', 'BUY', 'NEUTRAL', 'SELL', 'STRONG_SELL'].map(k => M.ACTIVITY[k][2]),
  ['Activity well above its norm', 'Activity above its norm', 'Activity near its norm', 'Activity below its norm', 'Activity well below its norm']);
check('activity pill keeps the composite states', ['STRONG_BUY', 'SELL'].map(k => M.ACTIVITY[k][0]), [M.COMPOSITE.STRONG_BUY[0], M.COMPOSITE.SELL[0]]);

// ── Options feed (fixture: the paper trader's feed preview on 28 Oct 2026) ──
const feed = {
  trading_date: '2026-10-28', series_expiry: '2026-11-23', entry_date: '2026-11-06', exit_date: '2026-11-19',
  signals: { v45_20: { signal: 0.0474, z: 0.232, r2: false }, v60_40: { signal: 0.1509, z: 0.701, r2: true } },
  recommendation: { phase: 'before_entry', next_entry: null, trades: [] }, positions: [],
  event: { results_date: '2026-11-03', entry: '2026-11-03', exit: '2026-11-04', status: 'pending',
           reading: { implied_move: 0.0552, threshold_rich: 0.0467, vol_view: 'rich', book: 'EVT_IFLY' } },
};
const ol = M.optLede(feed);
check('options headline before entry, both bullish', ol.head, 'Bullish: next paper entry Fri 6 Nov');
check('options deck names the results-day pricing', ol.deck,
  'Both revenue-trend signals are bullish, so the rule takes the bullish spreads. Bearish readings are logged, never traded. '
  + 'Results on Tue 3 Nov: the options price a 5.5% move, against a 4.67% threshold.');
const flat = { ...feed, signals: { v45_20: { signal: -0.01 }, v60_40: { signal: -0.02 } }, event: null };
check('options headline when neither signal is bullish', M.optLede(flat).head, 'No trade lined up: the revenue trend is not rising');
check('options headline in a trade', M.optLede({ ...feed, recommendation: { phase: 'in_trade', trades: [] },
  positions: [{ shadow: false }, { shadow: false }, { shadow: true }] }).head, 'Holding 2 paper spreads until Thu 19 Nov');
check('options headline between series', M.optLede({ ...feed, recommendation: { phase: 'after_exit', next_entry: '2026-12-14', trades: [] } }).head,
  'Between series: next paper entry Mon 14 Dec');
check('put credit spread legs', M.legsText([{ strike: 3150, type: 'PE', qty: -1 }, { strike: 3000, type: 'PE', qty: 1 }]),
  'Sell 3,150 put · Buy 3,000 put');
check('track rows drop shadows and attach the backtest', M.trackRows(
  [{ variant: 'v45_20', book: 'PCS', shadow: false, n: 1 }, { variant: 'v45_20', book: 'PCS', shadow: true, n: 1 }],
  { PCS: { mean: 0.22 } }), [{ variant: 'v45_20', book: 'PCS', shadow: false, n: 1, ref: { mean: 0.22 } }]);

// ── ADR bands (lib/strategy_bands.py; /api/models?view=bands on 20 Nov 2026) ─────
const bSrc = fs.readFileSync(path.join(__dirname, '..', 'lib', 'strategy_bands.py'), 'utf8');
check('strategy_bands.py states match the page', ['TURNING UP', 'TURNING DOWN', 'AT LOWER', 'AT UPPER', 'IN BAND'].every(k => bSrc.includes(`"${k}"`) && M.BAND[k]), true);
const mcxT = { date: '2026-11-19', close: 3645, line: 3333.7, z: 0.896, ratio: 1.0253, lo1: 2986.2, state: 'IN BAND' };
const bseT = { date: '2026-11-19', close: 3765, line: 4063.9, z: -0.9, ratio: 0.949, lo1: 3732.6, state: 'IN BAND' };
const bl = M.bandLede([{ name: 'MCX', available: true, today: mcxT }, { name: 'BSE', available: true, today: bseT }]);
check('bands headline with no flag', bl.head, 'No buy flag today: MCX above its line (+0.9 SD); BSE below its line (−0.9 SD).');
check('bands deck', bl.deck, 'MCX: ₹3,645 against a line of ₹3,334; the 10-day revenue average is above the 45-day (1.03×). '
  + 'BSE: ₹3,765 against a line of ₹4,064; the 10-day revenue average is below the 45-day (0.95×).');
check('bands headline names a flagged stock', M.bandLede([{ name: 'BSE', available: true, today: { ...bseT, z: -1.2, ratio: 1.02, state: 'TURNING UP' } },
  { name: 'MCX', available: false }]).head, 'BSE is flagged: turning up.');
const angT = { date: '2026-11-18', close: 338.3, line: 304.9, z: 1.03, ratio: 0.98, lo1: 272.5, state: 'TURNING DOWN' };
check('bands headline names an exit flag', M.bandLede([{ name: 'MCX', available: true, today: mcxT }, { name: 'Angel One', available: true, today: angT }]).head,
  'No buy flag today. Exit flag: Angel One (turning down).');
check('bands headline with a buy and an exit flag', M.bandLede([{ name: 'BSE', available: true, today: { ...bseT, z: -1.2, ratio: 1.02, state: 'TURNING UP' } },
  { name: 'Angel One', available: true, today: angT }]).head, 'BSE is flagged: turning up. Exit flag: Angel One (turning down).');
check('bands headline when nothing loaded', M.bandLede([{ name: 'BSE', available: false }]).head, 'No stock could be computed.');
check('turn-up needs price only', M.turnUpText(mcxT), 'Needs the price below ₹2,986 (18.1% lower).');
check('turn-up needs price and trend', M.turnUpText(bseT), 'Needs the price below ₹3,733 and the 10-day revenue average back above the 45-day.');
check('turn-up needs trend only', M.turnUpText({ ...bseT, close: 3700 }), 'Needs the 10-day revenue average back above the 45-day.');
check('turning up now', M.turnUpText({ ...bseT, state: 'TURNING UP' }), 'Turning up now.');

// ── ADR bands redesign: gauge, ribbon, calculator, count line, flip text ─────
check('gauge maps −3…+3 across the width', [M.gaugeX(-3, 300), M.gaugeX(0, 300), M.gaugeX(3, 300)], [0, 150, 300]);
check('gauge clamps beyond ±3', [M.gaugeX(-5, 300), M.gaugeX(9, 300)], [0, 300]);
check('gauge zone edges at ±1 and ±2', [M.gaugeX(-2, 600), M.gaugeX(-1, 600), M.gaugeX(1, 600), M.gaugeX(2, 600)], [100, 200, 400, 500]);
const rib = M.stateRuns([{ state: 'IN BAND' }, { state: 'IN BAND' }, { state: 'TURNING UP' }, { state: 'AT UPPER' }, { state: 'AT UPPER' }, { state: 'NO DATA' }]);
check('ribbon merges consecutive states', rib, [{ key: 'band', from: 0, to: 1 }, { key: 'up', from: 2, to: 2 }, { key: 'upper', from: 3, to: 4 }, { key: 'band', from: 5, to: 5 }]);
const mcxLine = { a: -384.0, b: 286.9, sd: 348, adr45: 12.96 };
const c15 = M.calcLine(mcxLine, 15);
check('calculator: MCX at ₹15 Cr', [Math.round(c15.line), Math.round(c15.buyWatch), Math.round(c15.trim)], [3920, 3224, 4616]);
check('calculator: empty, zero and negative refused', [M.calcLine(mcxLine, '').error, M.calcLine(mcxLine, 0).error, M.calcLine(mcxLine, -3).error].every(e => /above ₹0/.test(e)), true);
check('calculator: implausibly large refused', /within 5×/.test(M.calcLine(mcxLine, 100).error), true);
const mcxRatio = { a: -384.0, b: 286.9, mu: 0.02, sigma: 0.13, sd: null, adr45: 12.96, method: 'ratio' };
const r15 = M.calcLine(mcxRatio, 15);
check('calculator, ratio bands: centre × e^(±2σ) at ₹15 Cr', [Math.round(r15.line), Math.round(r15.buyWatch), Math.round(r15.trim)], [3999, 3083, 5186]);
check('calculator, ratio bands: a line below ₹0 is refused', /below ₹0/.test(M.calcLine(mcxRatio, 1).error), true);
check('band note, rupee', M.bandMethodText(mcxLine), 'bands at ±1 and ±2 SD of ₹348');
check('band note, ratio: asymmetric % either side', M.bandMethodText(mcxRatio), 'bands on actual ÷ line: ±1 SD is −12% / +14%, ±2 SD −23% / +30%');
check('views: line uses the state fields, ratio the rv_ fields and no states',
  [M.BAND_VIEWS.line.line, M.BAND_VIEWS.line.states, M.BAND_VIEWS.ratio.line, M.BAND_VIEWS.ratio.z, M.BAND_VIEWS.ratio.states], ['line', true, 'rv_line', 'rv_z', false]);
check('views: ratio view keeps only rows that have it', M.viewRows([{ line: 1 }, { line: 2, rv_line: 3 }, { line: 4, rv_line: null }], 'ratio').length, 1);
check('count line', M.bandCount([{ available: true, today: mcxT }, { available: true, today: bseT }, { available: true, today: angT }, { available: false }]),
  '3 stocks · 0 buy flags · 1 exit flag');
check('count line singular', M.bandCount([{ available: true, today: { ...bseT, state: 'TURNING UP' } }]), '1 stock · 1 buy flag · 0 exit flags');
check('flip text: exit flag', M.flipText(angT), 'Exit flag: trim longs, don’t short.');
check('flip text: in band uses the turn-up condition', M.flipText(mcxT), 'Needs the price below ₹2,986 (18.1% lower).');
check('flip text: lower band is a buy-watch', M.flipText({ ...bseT, state: 'AT LOWER', z: -2.2, close: 3300 }).startsWith('Buy-watch. '), true);

// ── ADR bands dates: the stocks can stop on different days (/api/models?view=bands on 25 Nov 2026) ─
const at = (t, date, close_date) => ({ available: true, today: { ...t, date, close_date } });
check('kicker: one date when every stock agrees', M.bandThrough([{ name: 'MCX', ...at(mcxT, '2026-11-23') }, { name: 'BSE', ...at(bseT, '2026-11-23') }]),
  'data through Mon\u00a023\u00a0Nov');
check('kicker: each stock’s date when they differ', M.bandThrough([{ name: 'MCX', ...at(mcxT, '2026-11-24') }, { name: 'BSE', ...at(bseT, '2026-11-23') },
  { name: 'Angel One', ...at(angT, '2026-11-20') }, { name: 'X', available: false }]), 'data through MCX\u00a024\u00a0Nov, BSE\u00a023\u00a0Nov, Angel\u00a0One\u00a020\u00a0Nov');
check('kicker: nothing loaded', M.bandThrough([{ name: 'BSE', available: false }]), '');
check('card date: price from the same day', M.bandDateText({ date: '2026-11-23', close_date: '2026-11-23' }), '23\u00a0Nov');
check('card date: NSE holiday carries the day before’s price', M.bandDateText({ date: '2026-11-24', close_date: '2026-11-23' }), '24\u00a0Nov (price\u00a023\u00a0Nov)');
check('card date: older payload without close_date', M.bandDateText({ date: '2026-11-24' }), '24\u00a0Nov');

console.log(failed ? `\n${failed} FAILED` : '\nAll Signals model tests passed.');
process.exit(failed ? 1 : 0);
