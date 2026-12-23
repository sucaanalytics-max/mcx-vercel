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
for (const f of ['core.js', 'value.js', 'signals.js']) {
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
check('momentum headline', l.head, 'Revenue has run hot for 3 trading days.');
check('momentum deck: ratio, cushion, price since the regime turned',
  l.deck, 'The 10-day average of ₹14.52 Cr is 1.21× the 45-day average of ₹11.99 Cr. At today’s 45-day average, it would have to fall below ₹12.58 Cr, a 13% drop, for the regime to cool. The share price is up 10.0% since the regime turned hot on 4 August.');
check('neutral headline says the neutral zone', M.momLede(Object.assign({}, snap, { regime: 'NEUTRAL', composite_signal: 'HOLD' }), { n: 2, capped: false, startIdx: 4 }, rows).head,
  'Revenue has been in the neutral zone for 2 trading days.');
check('a capped run says "more than"', M.momLede(snap, { n: 252, capped: true, startIdx: 0 }, rows).head, 'Revenue has run hot for more than 252 trading days.');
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
check('caveat: the composite card gets the short out-of-sample line', /^Since 11 Mar, out of sample: strong-buy days −\d+\.\d% over 2 days, all days [+−]\d+\.\d%$/.test(cv.short), true);
check('caveat: a record that holds up gets the same line, with its own figures', /^Since 11 Mar, out of sample: strong-buy days \+\d+\.\d% over 2 days/.test(cg.short), true);
check('caveat: history starting after 11 Mar has no short line', M.momCaveat(good.map(r => Object.assign({}, r, { date: '2026-05' + r.date.slice(7) })), 2).short, null);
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
check('ensemble headline names the biggest part', el.head, 'The activity score is high, led by exchange turnover running well above its 60-day norm.');
check('ensemble deck', el.deck, 'The score of +1.05 adds three parts: revenue +0.34, turnover +0.49 and the price gap to fair value +0.22. Between −0.5 and +0.5 is normal; beyond ±1.5 is very high or very low.');
const weak = JSON.parse(JSON.stringify(es));
Object.assign(weak.multi_factor, { revenue_z: 0.2, turnover_z: -0.1 }); weak.ecm.z_score = 0.1; weak.ensemble = { score: 0.0, signal: 'NEUTRAL' };
check('no strong part', M.ensLede(weak).head, 'The activity score is normal, with no part pulling hard either way.');
check('price gap in the lead', M.ensLede(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: -3 }) })).head,
  'The activity score is high, led by the price’s gap to fair value sitting well below its 60-day norm.');
check('ECM paragraph', M.ecmText(es, 16.32),
  'The price, ₹3,263.5, is 11.0% above the data-driven fair value of ₹2,941. Over the last 60 days the gap has averaged +16.3%, so today it is 0.73 standard deviations below its norm. '
  + 'The score counts a gap below its norm in favour of the price. That assumes the gap closes; MCX’s price has not been shown to do so.');
check('ECM paragraph, gap above its norm', / counts a gap above its norm against the price\. That assumes the gap closes/.test(M.ecmText(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: 1.2 }) }), 16.32)), true);
check('ECM paragraph, gap near its norm', / close to its norm, so this part adds little to the score\.$/.test(M.ecmText(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: 0.3 }) }), 16.32)), true);
check('no ensemble text promises the gap will close or names a half-life',
  [-2, -0.7, 0, 0.7, 2].some(zz => /expects|half-life|revert/i.test(M.ecmText(Object.assign({}, es, { ecm: Object.assign({}, es.ecm, { z_score: zz }) }), 16.32))), false);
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
check('options headline before entry, both bullish', ol.head, 'The revenue trend is bullish, so a paper trade is lined up for Fri 6 Nov.');
check('options deck names the results-day pricing', ol.deck,
  'Both revenue-trend signals are bullish, so the rule takes the bullish spreads. Bearish readings are logged, never traded. '
  + 'Results on Tue 3 Nov: the options price a 5.5% move, against a 4.67% threshold.');
const flat = { ...feed, signals: { v45_20: { signal: -0.01 }, v60_40: { signal: -0.02 } }, event: null };
check('options headline when neither signal is bullish', M.optLede(flat).head, 'No paper trade is lined up: the revenue trend is not rising.');
check('options headline in a trade', M.optLede({ ...feed, recommendation: { phase: 'in_trade', trades: [] },
  positions: [{ shadow: false }, { shadow: false }, { shadow: true }] }).head, 'Holding 2 paper spreads until Thu 19 Nov.');
check('options headline between series', M.optLede({ ...feed, recommendation: { phase: 'after_exit', next_entry: '2026-12-14', trades: [] } }).head,
  'No paper trade is open; the next entry date is Mon 14 Dec.');
check('put credit spread legs', M.legsText([{ strike: 3150, type: 'PE', qty: -1 }, { strike: 3000, type: 'PE', qty: 1 }]),
  'Sell 3,150 put · Buy 3,000 put');
check('track rows drop shadows and attach the backtest', M.trackRows(
  [{ variant: 'v45_20', book: 'PCS', shadow: false, n: 1 }, { variant: 'v45_20', book: 'PCS', shadow: true, n: 1 }],
  { PCS: { mean: 0.22 } }), [{ variant: 'v45_20', book: 'PCS', shadow: false, n: 1, variants: ['v45_20'], ref: { mean: 0.22 } }]);
// Both variants holding the same trade show it once (live feed, 30 Nov 2026)
const legP = [{ strike: 3500, type: 'PE', qty: -1, fill: 120 }, { strike: 3350, type: 'PE', qty: 1, fill: 60 }];
const legC = [{ strike: 3500, type: 'CE', qty: 1, fill: 110 }, { strike: 3700, type: 'CE', qty: -1, fill: 40 }];
const ledger = ['v45_20', 'v60_40'].flatMap(v => [
  { variant: v, book: 'CDS', status: 'closed', shadow: false, expiry: '2026-11-23', entry_date: '2026-11-06', ret: 0.3627, legs: legC },
  { variant: v, book: 'PCS', status: 'closed', shadow: false, expiry: '2026-11-23', entry_date: '2026-11-06', ret: 0.4302, legs: legP }]);
const tr = ['v45_20', 'v60_40'].flatMap(v => [{ variant: v, book: 'CDS', shadow: false, n: 1, mean_ret: 0.3627 }, { variant: v, book: 'PCS', shadow: false, n: 1, mean_ret: 0.4302 }]);
const merged = M.trackRows(tr, {}, ledger);
check('track rows: same trades under both variants merge', merged.map(r => [r.book, r.n, M.variantText(r.variants)]),
  [['CDS', 1, '45- and 60-day trend'], ['PCS', 1, '45- and 60-day trend']]);
const split = M.trackRows(tr, {}, ledger.map(t => t.variant === 'v60_40' && t.book === 'PCS' ? { ...t, legs: legC.map(l => ({ ...l, strike: l.strike + 100 })) } : t));
check('track rows: different trades stay apart', split.map(r => [r.book, M.variantText(r.variants)]),
  [['CDS', '45- and 60-day trend'], ['PCS', '45-day trend'], ['PCS', '60-day trend']]);
check('track rows without the ledger do not merge', M.trackRows(tr, {}).length, 4);
const recs = ['v45_20', 'v60_40'].flatMap(v => [{ variant: v, book: 'PCS', shadow: false, net_entry: -79.8, legs: legP },
  { variant: v, book: 'CDS', shadow: false, net_entry: 77.5, legs: legC }]);
check('recommended trades merge per book', M.mergeVariants(recs, M.recKey).map(t => [t.book, t.variants.length]), [['PCS', 2], ['CDS', 2]]);
check('a shadow trade does not merge into a live one',
  M.mergeVariants([recs[0], { ...recs[2], shadow: true }], M.recKey).length, 2);
check('headline counts a position both variants hold once', M.optLede({ ...feed, recommendation: { phase: 'in_trade', trades: [] },
  positions: ['v45_20', 'v60_40'].map(v => ({ variant: v, book: 'PCS', shadow: false, entry_date: '2026-12-14', mtm_per_lot: 500, legs: legP })) }).head,
  'Holding 1 paper spread until Thu 19 Nov.');
// The results stat: pending before the day, history once the exit day has gone
check('results stat while pending', M.eventStat(feed), { label: 'Results-day move priced', value: '5.5%', sub: 'Tue 3 Nov · above the 4.67% rich line' });
const pastFeed = { ...feed, trading_date: '2026-11-30', event: { results_date: '2026-11-03', entry: '2026-11-03', exit: '2026-11-04', status: 'no_trade', trade: null,
  reading: { implied_move: 0.0417, threshold_rich: 0.0467, vol_view: 'fair', book: null } } };
check('results stat after the event', M.eventStat(pastFeed), { label: 'Last results: move priced', value: '4.2%', sub: 'Tue 3 Nov · under the 4.67% rich line · no trade' });
check('results stat with no date', M.eventStat({ ...feed, event: null }), { label: 'Results day', value: '—', sub: 'no date set' });

// ── ADR bands (lib/strategy_bands.py; /api/models?view=bands on 20 Nov 2026) ─────
const bSrc = fs.readFileSync(path.join(__dirname, '..', 'lib', 'strategy_bands.py'), 'utf8');
check('strategy_bands.py states match the page', ['TURNING UP', 'TURNING DOWN', 'AT LOWER', 'AT UPPER', 'IN BAND'].every(k => bSrc.includes(`"${k}"`) && M.BAND[k]), true);
const mcxT = { date: '2026-11-19', close: 3645, line: 3333.7, z: 0.896, ratio: 1.0253, lo1: 2986.2, state: 'IN BAND' };
const bseT = { date: '2026-11-19', close: 3765, line: 4063.9, z: -0.9, ratio: 0.949, lo1: 3732.6, state: 'IN BAND' };
const sk = (name, t, method) => ({ name, available: true, method, today: { ...t, method } });
const bh = M.bandHead([sk('MCX', mcxT, 'ratio'), sk('BSE', bseT, 'rupee')]);
check('bands headline with no flag', bh.head, 'No buy or exit flag today: both stocks are in band.');
check('bands kicker drops "under validation"', bh.kicker, 'ADR bands');
check('bands deck: the band method; the date is the kicker\'s "data to"', [bh.deck, bh.dataTo], ['MCX bands on actual ÷ line', mcxT.date]);
check('bands deck: every stock in ₹', M.bandHead([sk('BSE', bseT, 'rupee')]).deck, 'bands in ₹');
check('bands headline, three in band', M.bandHead([sk('MCX', mcxT), sk('BSE', bseT), sk('X', mcxT)]).head, 'No buy or exit flag today: all three stocks are in band.');
check('bands headline names a flagged stock', M.bandHead([{ name: 'BSE', available: true, today: { ...bseT, z: -1.2, ratio: 1.02, state: 'TURNING UP' } },
  { name: 'MCX', available: false }]).head, 'BSE is flagged: turning up.');
const angT = { date: '2026-11-18', close: 338.3, line: 304.9, z: 1.03, ratio: 0.98, lo1: 272.5, state: 'TURNING DOWN' };
check('bands headline names an exit flag', M.bandHead([{ name: 'MCX', available: true, today: mcxT }, { name: 'Angel One', available: true, today: angT }]).head,
  'No buy flag today. Exit flag: Angel One (turning down).');
check('bands headline with a buy and an exit flag', M.bandHead([{ name: 'BSE', available: true, today: { ...bseT, z: -1.2, ratio: 1.02, state: 'TURNING UP' } },
  { name: 'Angel One', available: true, today: angT }]).head, 'BSE is flagged: turning up. Exit flag: Angel One (turning down).');
// Motilal Oswal is shown for context: its states are not counted as flags (its first test didn't support them)
const moT = { date: '2026-11-30', close: 1222, line: 765, z: 2.47, ratio: 1.11, lo1: 700, state: 'AT UPPER', method: 'rupee' };
const mo = { name: 'Motilal Oswal', available: true, method: 'rupee', today: moT };
check('bands: a Motilal Oswal flag is not headlined', M.bandHead([sk('MCX', mcxT, 'ratio'), sk('BSE', bseT, 'rupee'), mo]).head,
  'No buy or exit flag today: both stocks are in band.');
check('bands: the deck says Motilal Oswal is context only', M.bandHead([sk('MCX', mcxT, 'ratio'), mo]).deck.endsWith('Motilal Oswal: shown for context, not counted as flags'), true);
check('bands: other flags still headlined beside it', M.bandHead([{ name: 'Angel One', available: true, today: angT }, { ...mo, today: { ...moT, state: 'TURNING DOWN' } }]).head,
  'No buy flag today. Exit flag: Angel One (turning down).');
check('bands: only Motilal Oswal computed', M.bandHead([mo]).head, 'No buy or exit flag today.');
// A line that slopes down: a note instead of bands, never counted or charted
const noFit = { ...mo, fit_ok: false, fit_note: "Revenue line doesn't fit: price falls as revenue rises (slope −62.8 per ₹1 Cr of ADR45), so no bands are shown" };
check('no fit: the row is a note with a No fit label', (({ available, state, reason }) => ({ available, state, reason }))(M.snapRow(noFit)),
  { available: false, state: 'NO FIT', reason: noFit.fit_note });
check('no fit: fitOk false only when the API says so', [M.fitOk(noFit), M.fitOk(mo), M.fitOk({ name: 'MCX' })], [false, true, true]);
check('no fit: the deck says so, and it is not called context', M.bandHead([sk('MCX', mcxT, 'ratio'), noFit]).deck,
  'data through MCX\u00a019\u00a0Nov, Motilal\u00a0Oswal\u00a030\u00a0Nov · MCX bands on actual ÷ line · Motilal Oswal: revenue line doesn\'t fit, no bands');
check('no fit: a bad-fit stock that is not context-only is not counted either',
  M.bandHead([sk('MCX', mcxT, 'ratio'), { ...sk('BSE', { ...bseT, state: 'TURNING UP', z: -1.2, ratio: 1.02 }, 'rupee'), fit_ok: false }]).head,
  'No buy or exit flag today: MCX is in band.');
check('bands headline when nothing loaded', M.bandHead([{ name: 'BSE', available: false }]), { kicker: 'ADR bands', head: 'No stock could be computed.', deck: '', dataTo: null });
check('turn-up needs price only', M.turnUpText(mcxT), 'Needs the price below ₹2,986 (18.1% lower).');
check('turn-up needs price and trend', M.turnUpText(bseT), 'Needs the price below ₹3,733 and the 10-day revenue average back above the 45-day.');
check('turn-up needs trend only', M.turnUpText({ ...bseT, close: 3700 }), 'Needs the 10-day revenue average back above the 45-day.');
check('turning up now', M.turnUpText({ ...bseT, state: 'TURNING UP' }), 'Turning up now.');

// ── ADR bands: gauge, ribbon, calculator ─────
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
check('calculator, ratio bands: ±1 SD is centre × e^(±σ)', [Math.round(r15.lo1), Math.round(r15.hi1)], [Math.round(r15.line * Math.exp(-mcxRatio.sigma)), Math.round(r15.line * Math.exp(mcxRatio.sigma))]);
check('calculator, rupee: ±1 SD is line ± 1 SD in ₹', [Math.round(c15.hi1 - c15.line), Math.round(c15.line - c15.lo1), Math.round(c15.trim - c15.line)], [Math.round(mcxLine.sd), Math.round(mcxLine.sd), Math.round(2 * mcxLine.sd)]);
check('calculator, ratio bands: a line below ₹0 is refused', /below ₹0/.test(M.calcLine(mcxRatio, 1).error), true);
check('band note, rupee', M.bandMethodText(mcxLine), 'bands at ±1 and ±2 SD of ₹348');
check('band note, ratio: asymmetric % either side', M.bandMethodText(mcxRatio), 'bands on actual ÷ line: ±1 SD is −12% / +14%, ±2 SD −23% / +30%');
check('views: line uses the state fields, ratio the rv_ fields and no states',
  [M.BAND_VIEWS.line.line, M.BAND_VIEWS.line.states, M.BAND_VIEWS.ratio.line, M.BAND_VIEWS.ratio.z, M.BAND_VIEWS.ratio.states], ['line', true, 'rv_line', 'rv_z', false]);
check('views: ratio view keeps only rows that have it', M.viewRows([{ line: 1 }, { line: 2, rv_line: 3 }, { line: 4, rv_line: null }], 'ratio').length, 1);
// ── ADR bands dates: the stocks can stop on different days (/api/models?view=bands on 25 Nov 2026) ─
const at = (t, date, close_date) => ({ available: true, today: { ...t, date, close_date } });
check('deck: no date of its own when every stock agrees (the kicker has it)', M.bandThrough([{ name: 'MCX', ...at(mcxT, '2026-11-23') }, { name: 'BSE', ...at(bseT, '2026-11-23') }]), '');
check('kicker "data to": the latest date any stock shows', M.bandHead([{ name: 'MCX', ...at(mcxT, '2026-11-24') }, { name: 'BSE', ...at(bseT, '2026-11-23') }]).dataTo, '2026-11-24');
check('kicker: each stock’s date when they differ', M.bandThrough([{ name: 'MCX', ...at(mcxT, '2026-11-24') }, { name: 'BSE', ...at(bseT, '2026-11-23') },
  { name: 'Angel One', ...at(angT, '2026-11-20') }, { name: 'X', available: false }]), 'data through MCX\u00a024\u00a0Nov, BSE\u00a023\u00a0Nov, Angel\u00a0One\u00a020\u00a0Nov');
check('kicker: nothing loaded', M.bandThrough([{ name: 'BSE', available: false }]), '');
check('card date: price from the same day', M.bandDateText({ date: '2026-11-23', close_date: '2026-11-23' }), '23\u00a0Nov');
check('card date: NSE holiday carries the day before’s price', M.bandDateText({ date: '2026-11-24', close_date: '2026-11-23' }), '24\u00a0Nov (price\u00a023\u00a0Nov)');
check('card date: older payload without close_date', M.bandDateText({ date: '2026-11-24' }), '24\u00a0Nov');

// ── ADR bands page: snapshot rows, sensitivity strip, signals table (/api/models?view=bands on 29 Nov 2026) ─
const mcxLive = { date: '2026-11-27', close_date: '2026-11-27', close: 3900, line: 3410.6, z: 0.96, z_week: 0.725, ratio: 1.3218, adr45: 14.315,
  lo1: 2966.0, lo2: 2579.4, hi2: 4509.8, a: 379.144, b: 215.016, n: 531, sd: null, mu: -0.01351, sigma: 0.13967, method: 'ratio', state: 'IN BAND' };
const bseLive = { date: '2026-11-27', close_date: '2026-11-27', close: 3945, line: 4243.9, z: -0.903, z_week: -0.714, ratio: 0.9884, adr45: 22.67,
  lo1: 3913.0, lo2: 3582.2, hi2: 4905.6, a: 313.717, b: 173.366, n: 861, sd: 330.9, method: 'rupee', state: 'IN BAND' };
const sm = M.snapRow({ name: 'MCX', available: true, method: 'ratio', today: mcxLive });
check('snapshot: MCX row equals the live card', [sm.close, sm.date, sm.line, sm.gap, sm.z, sm.zWeek, sm.trend, sm.state],
  ['₹3,900', '27 Nov', '₹3,411', '+14.3%', '+0.96', '+0.73', '↑ 1.32×', 'IN BAND']);
check('snapshot: bands are today’s ±2 SD (the chart’s labels)', [sm.buyWatch, sm.trim], ['₹2,579', '₹4,510']);
check('snapshot: ratio method', [sm.method, sm.methodNote], ['ratio', 'bands on actual ÷ line: ±1 SD is −13% / +15%, ±2 SD −24% / +32%']);
check('snapshot: trend up shows the turn-up condition', sm.hint, 'Turning up needs the price below ₹2,966 (23.9% lower).');
const sb = M.snapRow({ name: 'BSE', available: true, method: 'rupee', today: bseLive });
check('snapshot: rupee method', [sb.method, sb.methodNote], ['₹', 'bands at ±1 and ±2 SD of ₹331']);
check('snapshot: trend down but within 0.5 SD of −1 shows the hint', sb.hint,
  'Turning up needs the price below ₹3,913 and the 10-day revenue average back above the 45-day.');
check('snapshot: trend down, far from −1: no hint', M.snapRow({ name: 'BSE', available: true, today: { ...bseLive, z: 0.2 } }).hint, '');
check('snapshot: 0.5 SD edge counts (z −1.5 and −0.5)', [-1.5, -0.5, -0.49].map(z => M.snapRow({ name: 'B', available: true, today: { ...bseLive, z } }).hint !== ''), [true, true, false]);
check('snapshot: turning up shows no hint', M.snapRow({ name: 'B', available: true, today: { ...bseLive, z: -1.2, ratio: 1.02, state: 'TURNING UP' } }).hint, '');
for (const st of ['TURNING UP', 'AT LOWER', 'IN BAND', 'AT UPPER', 'TURNING DOWN']) {
  check(`snapshot: state ${st} passes through with its pill`, M.snapRow({ name: 'X', available: true, today: { ...bseLive, state: st } }).state === st && !!M.BAND[st], true);
}
check('snapshot: unavailable stock is NO DATA with its reason', M.snapRow({ name: 'BSE', available: false, reason: 'needs a read key' }),
  { name: 'BSE', available: false, state: 'NO DATA', reason: 'needs a read key' });
check('snapshot: available but no today is NO DATA', M.snapRow({ name: 'X', available: true }).state, 'NO DATA');
check('snapshot: gap below the line is negative', sb.gap, '−7.0%');
check('snapshot: holiday price date', M.snapRow({ name: 'X', available: true, today: { ...bseLive, date: '2026-11-24', close_date: '2026-11-23' } }).date,
  '24 Nov (price 23 Nov)');

const sr = M.sensRows(mcxLive);
check('sensitivity: 0.8 / 1.0 / 1.2 / 1.4 × today', sr.map(r => r.k), [0.8, 1, 1.2, 1.4]);
check('sensitivity: rows equal calcLine at the same ADR', sr.every(r => { const c = M.calcLine(mcxLive, mcxLive.adr45 * r.k);
  return r.line === c.line && r.buyWatch === c.buyWatch && r.trim === c.trim && r.adr === mcxLive.adr45 * r.k; }), true);
check('sensitivity: today’s column equals the old calculator’s Today (MCX, 29 Nov)', [Math.round(sr[1].line), Math.round(sr[1].buyWatch), Math.round(sr[1].trim)], [3411, 2579, 4510]);
check('sensitivity, rupee: ±2 SD in ₹', M.sensRows(bseLive).map(r => Math.round(r.trim - r.line)), [662, 662, 662, 662]);

// History for the signals table: 30 rows, the 10-day above the 45-day from row 5 to the end
const hist = Array.from({ length: 30 }, (_, i) => ({ date: `2026-10-${String(i + 1).padStart(2, '0')}`, close: 100 + i, ratio: i >= 5 ? 1.05 : 0.95 }));
const flagsFx = { turning_up: { date: '2026-10-03', sessions_ago: 27, active: false }, lower_band: null,
                  upper_band: { date: '2025-08-20', sessions_ago: 300, active: false }, turning_down: { date: '2026-10-29', sessions_ago: 1, active: true } };
const eps = [{ flag: 'turning_down', date: '2026-10-29', ret: null }];
const verdictFx = { rules: [{ rule: 'Turning up', verdict: 'Most promising, not for MCX', detail: '52 episodes; MCX alone +1.5%' },
  { rule: 'Trade at ±2 SD', verdict: 'Not proven', detail: 'About 1 trade a year per stock; 8 test trades' },
  { rule: 'Turning down / top of the band', verdict: 'Exit flag, not a short', detail: 'Shorts lost in the rising market; returns below average' },
  { rule: 'Revenue trend (10d > 45d), long only', verdict: 'Not proven', detail: 'Lagged buy-and-hold on MCX: +137% against +212%; the earlier Sharpe 2.3 was against cash' }] };
const sig = M.signalRows({ name: 'MCX', today: { ...mcxLive, date: '2026-10-30' }, history: hist, flags: flagsFx, episodes: eps }, verdictFx);
check('signals: five rules in order', sig.map(r => r.name), ['Turning up', 'At lower band', 'At upper band', 'Turning down', 'Revenue trend alone']);
check('signals: rule definitions', sig.map(r => r.rule), ['ADR10 > ADR45 and z ≤ −1', 'z ≤ −2', 'z ≥ +2', 'ADR10 < ADR45 and z ≥ +1', 'ADR10 > ADR45']);
check('signals: actions are long / buy-watch / trim, never short', sig.map(r => r.action),
  ['Long, small size', 'Buy-watch', 'Trim longs, not short', 'Trim longs, not short', 'Long']);
check('signals: today', sig.map(r => r.today), ['—', '—', '—', 'Active', 'Active']);
check('signals: turning up last fired with its 20-day return from history', [sig[0].last, sig[0].ret, sig[0].retUp],
  ['3 Oct · 27 sessions ago', '20-day return +19.6%', true]);
check('signals: a flag that never fired', [sig[1].last, sig[1].ret], ['Never', '']);
check('signals: an old flag outside the range: date with year, no return', [sig[2].last, sig[2].ret], ['20 Aug 2025 · 300 sessions ago', '']);
check('signals: a recent flag is still open (from episodes)', [sig[3].last, sig[3].ret, sig[3].retUp], ['29 Oct · 1 session ago', '20-day return open', null]);
check('signals: revenue trend starts where the 10-day crossed (return rounded to 4 dp first, as episodes())', [sig[4].last, sig[4].ret], ['6\u00a0Oct · 24 sessions ago', '20-day return +19.1%']);
check('signals: tested result is the verdict and its first clause', sig.map(r => r.tested),
  [{ verdict: 'Most promising, not for MCX', detail: '52 episodes' }, { verdict: 'Not proven', detail: 'About 1 trade a year per stock' },
   { verdict: 'Exit flag, not a short', detail: 'Shorts lost in the rising market' }, { verdict: 'Exit flag, not a short', detail: 'Shorts lost in the rising market' },
   { verdict: 'Not proven', detail: 'Lagged buy-and-hold on MCX: +137% against +212%' }]);
check('signals: status on MCX: nothing is live, the revenue trend lagged buy-and-hold', sig.map(r => r.status), ['Not proven', 'Not proven', 'Exit only', 'Exit only', 'Not proven']);
check('signals: status on BSE: turning up is live, the trend alone is not proven',
  M.signalRows({ name: 'BSE', today: bseLive, history: hist, flags: flagsFx }, verdictFx).map(r => r.status), ['Live', 'Not proven', 'Exit only', 'Exit only', 'Not proven']);
check('signals: every Motilal Oswal status is Not proven',
  M.signalRows({ name: 'Motilal Oswal', today: bseLive, history: hist, flags: flagsFx }, verdictFx).map(r => r.status), Array(5).fill('Not proven'));
check('signals: episodes give the return when the flag is in them', M.signalRows({ name: 'BSE', today: bseLive, history: [], flags: flagsFx,
  episodes: [{ flag: 'turning_up', date: '2026-10-03', ret: -0.0383 }] }, verdictFx)[0].ret, '20-day return −3.8%');
const trendOn = M.signalRows({ name: 'MCX', today: mcxLive, history: hist.map(r => ({ ...r, ratio: 1.1 })), flags: {} }, null);
check('signals: trend on through the whole range', [trendOn[4].today, trendOn[4].last], ['Active', 'Before 1 Oct · on through the range']);
check('signals: no verdict', trendOn[0].tested, { verdict: '—', detail: '' });
check('signals: trend never on in range', M.signalRows({ name: 'MCX', today: mcxLive, history: hist.map(r => ({ ...r, ratio: 0.9 })), flags: {} }, null)[4].last, 'Not in range');
check('signals: the rules match lib/strategy_bands.py FLAG_TESTS', M.SIGNAL_RULES.filter(r => r.key !== 'trend').every(r => bSrc.includes(`("${r.key}"`)), true);
check('signals: verdict names exist in lib/strategy_bands.py', M.SIGNAL_RULES.every(r => bSrc.includes(`"rule": "${r.verdict}"`)), true);

// ── The Signals page: is revenue rising, and is it in the price? ──
{
  const day = i => new Date(Date.UTC(2026, 5, 1 + i)).toISOString().slice(0, 10);
  // Real 45- and 10-day averages of a made-up revenue, so the arithmetic is checked end to end
  const build = (rev, z = () => 0, close = i => 100 + i) => {
    const avg = (i, n) => rev.slice(i - n + 1, i + 1).reduce((a, b) => a + b, 0) / n;
    return rev.map((v, i) => ({ date: day(i), rev_cr: v, adr45: i >= 44 ? avg(i, 45) : null, adr10: i >= 9 ? avg(i, 10) : null, z: z(i), close: close(i) })).slice(44);
  };
  const flat = (n, v) => Array(n).fill(v);
  const up = build([...flat(104, 10), ...flat(10, 20)]);                       // 45-day = (35×10 + 10×20) / 45
  const t = M.trendOf(up);
  check('trend: rising, on 20 sessions ago, and how long', [t.key, t.up, r2(t.chg), r2(t.ratio), t.days, t.capped], ['RISING', true, 22.22, 1.64, 10, false]);
  check('trend: no change on 20 sessions ago is not rising', M.trendOf(build(flat(70, 10))).key, 'FALLING');
  check('trend: too short', M.trendOf(up.slice(0, 20)), null);
  check('trend: cooling and picking up', [M.trendOf(build([...flat(54, 10), ...flat(12, 20), ...flat(8, 5)])).key, M.trendOf(build([...flat(60, 10), ...flat(12, 2), ...flat(8, 14)])).key], ['COOLING', 'RECOVERING']);
  // 45-day flat at 10, then ten 20s. At a pace of 5 each session swaps a 10 for a 5: 550/45 falls 5/45 a session, against
  // the level 20 back, which climbs from 450/45 by 10/45 a session once it reaches the 20s (k = 11 on).
  // k = 13: 550 − 65 = 485 against 450 + 30 = 480, still above; k = 14: 480 against 490, below.
  check('turn date: by hand', M.turnsIn(up, 5), 14);
  check('turn date: never, at a pace that keeps it rising', M.turnsIn(up, 40, 20), null);
  check('turn date: from falling to rising', M.turnsIn(build([...flat(104, 10), ...flat(10, 5)]), 30), 3);      // 400 + 20k > 450
  const px = o => M.stretchOf({ close: 100, line: 80, hi1: 110, z: 0.5, ...o });
  check('price: thresholds at ±1 SD, and just short within 2%', [px({ z: 1, hi1: 100 }).key, px({ z: 0.99, hi1: 101 }).key, px({}).key, px({ z: -1 }).key, px({ z: -0.99 }).key, r2(px({}).gap), r2(px({}).room)],
    ['STRETCHED', 'NEAR', 'NORMAL', 'LOW', 'NORMAL', 25, 10]);
  check('price: no reading', M.stretchOf({ z: null }), null);
  // 80 sessions with a rising trend from session 20 on; stretched on sessions 30-34 and 40 (two spells)
  const n = 80, rows = Array.from({ length: n }, (_, i) => ({ date: day(i), rev_cr: 12, adr45: 10 + i, adr10: 10, close: 100 + i, z: (i >= 30 && i <= 34) || i === 40 ? 1.2 : 0 }));
  const lk = M.likeToday(rows), by = Object.fromEntries(lk.rows.map(r => [r.key, r]));
  check('days like today: cells, days with an outcome, spells', [lk.today, by.UP_S.n, by.UP_S.spells, by.UP_N.n, by.UP_N.spells, by.DN_N.n, by.DN_N.avg], ['UP_N', 6, 2, 33, 3, 0, null]);
  const ret = i => ((100 + i + 21) / (100 + i + 1) - 1) * 100;
  check('days like today: share from the next close over 20 sessions', r2(by.UP_S.avg), r2([30, 31, 32, 33, 34, 40].reduce((a, i) => a + ret(i), 0) / 6));
  check('days like today: next 20 sessions of revenue against that day\'s 45-day average', r2(by.UP_S.rev), r2([30, 31, 32, 33, 34, 40].reduce((a, i) => a + (12 / (10 + i) - 1) * 100, 0) / 6));
  const cut = M.likeToday(rows, d => d >= day(33));
  check('days since the rules were fixed: only those days, a running spell counts from the cut', [cut.rows[1].n, cut.rows[1].spells, cut.all.n], [3, 2, 26]);
  check('no day since the rules were fixed yet', M.likeToday(rows, d => d >= '2030-01-01').all, null);
  // ── The chain ──
  const acts = [['Q1 FY26', 1, 100], ['Q2 FY26', 2, 120], ['Q3 FY26', 3, 110], ['Q4 FY26', 4, 130], ['Q1 FY27', 1, 125], ['Q2 FY27', 2, 200]]
    .map(([quarter, q_num, pat_cr]) => ({ quarter, q_num, fy: quarter.slice(3), pat_cr, fo_revenue_cr: 300 }));
  const qtr = (lo, hi, o = {}) => ({ actuals: acts, current_quarter: { quarter: 'Q3 FY27', q_num: 3, fy: 'FY27', trading_days_total: 65, trading_days_elapsed: 58, completion_pct: 89, revenue_actual_cr: 310, pat_projected_cr: 1, pat_low_cr: 1, pat_high_cr: 1 },
    non_fo: { pat_projected_cr: (lo + hi) / 2, pat_low_cr: lo, pat_high_cr: hi }, runrate_backtest: { rows: [
      { quarter: 'Q4 FY26', point: 0.5, pat_projected_cr: 105, reported_pat_cr: 130 }, { quarter: 'Q2 FY27', point: 0.5, pat_projected_cr: 150, reported_pat_cr: 200 },
      { quarter: 'Q2 FY27', point: 0, pat_projected_cr: null, reported_pat_cr: 200 }, { quarter: 'Q1 FY26', point: 0, pat_projected_cr: 1, reported_pat_cr: 100 }] }, ...o });
  check('profit: the whole range has to clear the last reported quarter', [[201, 220], [200, 220], [180, 200], [180, 199]].map(([a, b]) => MCX.profit.of(qtr(a, b)).key), ['YES', 'CLOSE', 'CLOSE', 'NO']);
  const pf = MCX.profit.of(qtr(210, 230));
  check('profit: against the last quarter and the same quarter a year ago', [pf.prev.quarter, r2(pf.onPrev), pf.ago.quarter, r2(pf.onAgo), pf.left], ['Q2 FY27', 10, 'Q3 FY26', 100, 7]);
  check('profit: direction record leaves out quarters with no projection or no quarter before', pf.record, [{ point: 0.5, ok: 1, n: 2 }]);
  // Until a finished quarter's results are entered it is the one to judge, not the quarter just started
  const jan = qtr(150, 260, { awaiting: { current_quarter: { quarter: 'Q3 FY27', q_num: 3, fy: 'FY27', trading_days_total: 65, trading_days_elapsed: 65, completion_pct: 100, revenue_actual_cr: 320, results_due: '2027-02-14' }, non_fo: { pat_projected_cr: 215, pat_low_cr: 205, pat_high_cr: 225 } } });
  jan.current_quarter = { ...jan.current_quarter, quarter: 'Q4 FY27', q_num: 4, trading_days_elapsed: 2 };
  check('profit: a finished quarter leads until its results are in', (p => [p.key, p.quarter, p.left, p.due, p.prev.quarter])(MCX.profit.of(jan)), ['YES', 'Q3 FY27', 0, '2027-02-14', 'Q2 FY27']);
  check('profit: the running quarter, on request, against the finished one\'s estimate', (p => [p.key, p.quarter, p.prev.quarter, p.prev.pat_cr, p.due, p.ago.quarter])(MCX.profit.of(jan, true)), ['CLOSE', 'Q4 FY27', 'Q3 FY27', 215, null, 'Q4 FY26']);
  check('profit: a new quarter with no projection, no feed', [MCX.profit.of(qtr(1, 2, { non_fo: null, current_quarter: { quarter: 'Q3 FY27', q_num: 3, fy: 'FY27', pat_projected_cr: null, pat_low_cr: null, pat_high_cr: null } })), MCX.profit.of(null)], [null, null]);

  const vRow = (date, price, base = 100) => ({ date, price, fair_bear: base * 0.8, fair_base: base, fair_bull: base * 1.2 });
  const valn = (o = {}) => ({ snapshot: { latest_price: 110, latest_price_date: day(79), fair_value: { bear: 80, base: 100, bull: 120 },
      eps_chain: { ma45_rev_cr: 10, diluted_shares_cr: 25, pat_margin: 0.5, non_fo_rev_cr: 50, trading_days: 250 } }, pe_bands: { mean: 1 }, history: [], ...o });
  check('value: 5% above fair value still counts, then up to the bull value', [70, 105, 105.01, 120, 120.01].map(x => M.valueOf(valn(), x).key), ['YES', 'YES', 'NOT_QUITE', 'NOT_QUITE', 'NO']);
  const vv = M.valueOf(valn(), 110);                                      // (110 / 1 × 25 / 0.5 − 50) / 250 = 21.8 a day
  check('value: the revenue the price needs, by hand', [r2(vv.need), r2(vv.short), r2(vv.fair), vv.house], [21.8, 118, 105, null]);
  check('value: the stored close when the bands give none; no feed', [M.valueOf(valn(), null).price, M.valueOf(null, 100)], [110, null]);
  const vh = Array.from({ length: 60 }, (_, i) => vRow(day(i), i < 5 || (i >= 10 && i < 12) ? 100 : 110)), vr = M.valueRecord(M.valueRows({ history: vh }), () => true);
  check('value: days, spells and returns from the next close', [vr.rows.map(r => [r.key, r.n, r.spells]), r2(vr.rows[0].avg), vr.all.n], [[['YES', 7, 2], ['NOT_QUITE', 32, 2], ['NO', 0, 0]], r2((4 * 10 + 10) / 7), 39]);

  const hist = rows.map(r => ({ ...r, adr10: r.adr45 * 1.1, line: r.close * 0.9, hi1: r.close * (r.z >= 1 ? 0.99 : 1.2) }));
  const stock = (h, o = {}) => ({ name: 'MCX', available: true, history: h, today: h[h.length - 1], ...o });
  const at = (k, f) => hist.map((r, i) => (i === hist.length - 1 - k ? { ...r, ...f(r) } : r));
  const near = at(0, r => ({ hi1: r.close * 1.01 })), full = { mcx: stock(near), quarterly: qtr(210, 230), valuation: valn({ history: [vRow(day(74), 90), vRow(day(76), 110), vRow(day(78), 110)] }) };
  full.valuation.snapshot.fair_value = { bear: 100, base: 165, bull: 200 };     // the close is 179
  const c = M.chainOf(full);
  check('chain: answers', c.links.map(l => l.answer), ['Yes', 'Yes', 'Not quite', 'Barely']);
  check('chain: a tie goes to the earlier link', [c.weakest, c.sound], ['value', false]);
  check('chain: one close for every link', [c.close, c.by.value.d.price, c.date], [179, 179, day(79)]);
  check('chain: the last different answer', [c.by.value.was, c.by.price.was, c.by.revenue.was, c.by.profit.was], [{ answer: 'Yes', date: day(74) }, { answer: 'Yes', date: day(78) }, null, null]);
  const five = k => M.chainOf({ mcx: stock(at(k, r => ({ z: 1.3, hi1: r.close * 0.98 }))) }).by.price.was;
  check('chain: looks back five sessions, not six', [five(5) && five(5).answer, five(6)], ['No', null]);
  check('chain: the worst answer is the weakest link', M.chainOf({ ...full, quarterly: qtr(150, 180) }).weakest, 'profit');
  const only = M.chainOf({ quarterly: qtr(210, 230) });
  check('chain: a missing feed leaves its links unanswered', [only.links.map(l => l.answer), only.weakest, only.sound], [[null, 'Yes', null, null], 'profit', true]);
  check('chain: nothing loaded', [M.chainOf({}).weakest, M.chainLede(M.chainOf({})).head], [null, 'Not enough data to read the case for MCX.']);

  const lede = (r, p, v, x) => {
    const k = { revenue: r, profit: p, value: v, price: x }, by = Object.fromEntries(Object.entries(k).map(([id, key]) => [id, { id, key, sev: key ? M.ANSWERS[id][key][0] : null,
      d: { revenue: { up: r !== 'FALLING' && r !== 'RECOVERING', ratio: 0.9, chg: -3 }, profit: pf, value: { ...vv, pe: 40 }, price: { gap: 14, level: 110, room: 1 } }[id] }]));
    const known = Object.values(by).filter(l => l.key), top = Math.max(0, ...known.map(l => l.sev));
    return M.chainLede({ by, weakest: known.length ? known.find(l => l.sev === top).id : null, sound: top === 0 });
  };
  check('headline', [['COOLING', 'YES', 'NOT_QUITE', 'NEAR'], ['RISING', 'YES', 'YES', 'NORMAL'], ['RISING', 'YES', 'YES', 'STRETCHED'], ['RISING', 'CLOSE', 'NOT_QUITE', 'STRETCHED'], ['RISING', 'NO', 'NO', 'NORMAL'],
      ['FALLING', 'YES', 'YES', 'NORMAL'], ['FALLING', 'NO', 'NOT_QUITE', 'NORMAL'], ['COOLING', null, null, 'NEAR'], [null, 'YES', null, null], [null, null, 'YES', null]].map(a => lede(...a).head),
    ['MCX’s revenue and profit are rising, but the price already counts on more.', 'MCX’s revenue and profit are rising, and today’s revenue supports the price.',
     'MCX’s revenue and profit are rising, but the price is stretched against its revenue line.', 'MCX’s revenue is rising and profit is close to Q2’s, but the price is stretched and counts on more revenue.',
     'MCX’s revenue is rising but profit looks set to fall, and the price counts on far more.', 'MCX’s profit is rising though the revenue trend is falling, but today’s revenue supports the price.',
     'MCX’s revenue and profit are falling, and the price already counts on more.', 'MCX’s revenue is rising, but the price is just short of stretched.', 'MCX’s profit is rising.', 'MCX: today’s revenue supports the price.']);
  // Every combination reads as one sentence, with nothing undefined
  const bad = [], keys = id => [...Object.keys(M.ANSWERS[id]), null];
  for (const r of keys('revenue')) for (const p of keys('profit')) for (const v of keys('value')) for (const x of keys('price')) {
    const l = lede(r, p, v, x), all = l.head + l.deck;
    if (/undefined|NaN|null|, \.|’s \.|\bBuy\b|\bSell\b/.test(all) || !/\.$/.test(l.head) || (l.head.match(/\./g) || []).length !== 1) bad.push([r, p, v, x, all]);
  }
  check('headline: all combinations', bad, []);

  const lv = M.levelsOf(c, { a10: 11, a45: null }, { held: 2, exit: '2026-12-24', mtm: -60 });
  check('levels to watch', lv.map(r => [r.level, r.dist]), [['₹181 or above', '1.0% above the last close'], ['₹173 or below', '3.2% below the last close'], ['About 11 trading days at the 10-day pace, not within 60 at the 45-day pace', 'Rising for more than 60 trading days'],
    ['7 sessions left', 'Likely profit ₹210 to 230 Cr'], [MCX.fmt.day('2026-12-24'), 'Marked at −₹60']]);
  check('levels: only what was read', M.levelsOf(only, null, null).map(r => r.what), ['Q3 ends']);
  // The options book: a trade both signals took counts once
  const leg = [{ qty: 1, type: 'CE', strike: 4000, fill: 10 }], tr = (variant, book, r) => ({ variant, book, n: 1, mean_ret: r, hit: 1 });
  const closed = (variant, book, r) => ({ variant, book, ret: r, status: 'closed', expiry: 'x', entry_date: 'y', legs: leg });
  const pos = (variant, book, m) => ({ variant, book, entry_date: 'z', mtm_per_lot: m, legs: leg });
  const feed = { success: true, latest: { trading_date: '2026-12-22', exit_date: '2026-12-24', signals: { v45_20: { signal: 0.06 }, v60_40: { signal: 0.11 } },
      positions: [pos('v45_20', 'CDS', -100), pos('v60_40', 'CDS', -100), pos('v45_20', 'PCS', 40), pos('v60_40', 'PCS', 40)] }, backtest: {},
    track: [tr('v45_20', 'CDS', 0.36), tr('v60_40', 'CDS', 0.36), tr('v45_20', 'PCS', 0.43), tr('v60_40', 'PCS', 0.43)],
    trades: [closed('v45_20', 'CDS', 0.36), closed('v60_40', 'CDS', 0.36), closed('v45_20', 'PCS', 0.43), closed('v60_40', 'PCS', 0.43)] };
  const b = M.bookOf(feed);
  check('options book', [b.held, b.mtm, b.exit, b.bulls, b.closed, r2(b.mean), b.wins], [2, -60, '2026-12-24', 2, 2, 39.5, 2]);
  check('options book: no feed', M.bookOf({ success: false }), null);
  // No Buy or Sell on the page or in the two reworded sections
  const src = require('fs').readFileSync(require('path').join(__dirname, '../assets/js/signals.js'), 'utf8');
  const part = (a, z) => src.slice(src.indexOf(a), src.indexOf(z, src.indexOf(a)));
  check('no Buy / Sell label outside the record', [part('  function loadView()', '  //  Momentum\n'), part('  function loadMomentum()', '  function renderMoLog()'), part('  function rulesHtml()', '  // ── The Buy / Sell rules'), part('  function loadModels()', "  lazyEvidence('enEvidence'")]
    .map(x => x.length > 500 && /COMPOSITE|'(Strong )?([Bb]uy|[Ss]ell)/.test(x)), [false, false, false, false]);
}

console.log(failed ? `\n${failed} FAILED` : '\nAll Signals model tests passed.');
process.exit(failed ? 1 : 0);
