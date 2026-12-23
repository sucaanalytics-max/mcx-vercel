#!/usr/bin/env node
/* Unit tests for the Today page's calculations (MCX.todayModel in assets/js/today.js).
   Run:  node scripts/test_today_js.js */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

global.window = global;
global.MCX_TEST = true;                       // load the model only, no page wiring
global.document = { hidden: false, addEventListener() {}, documentElement: { dataset: {}, classList: { contains: () => false, toggle() {} } } };
global.localStorage = { getItem: () => null, setItem() {} };
for (const f of ['core.js', 'today.js', 'value.js', 'signals.js']) {   // signals.js: the case's answers and wording
  const file = path.join(__dirname, '..', 'assets', 'js', f);   // our own sources, run in this context
  vm.runInThisContext(fs.readFileSync(file, 'utf8'), { filename: file });
}
const M = MCX.todayModel;

let failed = 0;
function check(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  console.log((ok ? 'PASS ' : 'FAIL ') + name + (ok ? '' : `: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`));
  if (!ok) failed++;
}
const r2 = v => Math.round(v * 100) / 100;
const pct2 = (a, b) => Math.abs((a / b - 1) * 100);

// Which sessions the likely range comes from (accuracy.basis from lib/home_view.py)
const accAll = { sessions: 90, first: '2026-07-24', last: '2026-12-07', basis: 'all', model_since: '2026-12-09', model_sessions: 0, min_sessions: 40 };
const spanAll = MCX.fmt.span('2026-07-24', '2026-12-07');
check('basis: fallback says the sessions predate the model and when it switches', M.trustBasis(accAll, '4 part-day sessions and 2 US market holidays'),
  `Measured on the last 90 normal trading days (${spanAll}); 4 part-day sessions and 2 US market holidays left out. `
  + 'All ran on earlier versions of the projection model, which changed for the 9 Dec session; the range will use only sessions from then on once 40 have closed (none yet).');
check('basis: some sessions on the current model, still under 40', M.trustBasis(Object.assign({}, accAll, { model_sessions: 12 }), ''),
  `Measured on the last 90 normal trading days (${spanAll}). 12 ran on the current projection model and the rest on earlier versions; `
  + 'it changed for the 9 Dec session, and the range will use only sessions from then on once 40 have closed.');
check('basis: current model only', M.trustBasis(Object.assign({}, accAll, { basis: 'model', sessions: 45, first: '2026-12-09', last: '2027-02-12', model_sessions: 45 }), ''),
  'Measured on the last 45 normal trading days (' + MCX.fmt.span('2026-12-09', '2027-02-12') + '). All ran on the projection model in use since the 9 Dec session.');
check('basis: an older payload without a basis still names its sessions', M.trustBasis({ sessions: 90, first: '2026-07-24', last: '2026-12-07' }, ''),
  `Measured on the last 90 normal trading days (${spanAll}).`);
const accExp = { today_type: { day_type: 'EXPIRY', sessions: 4, share_pct: 7.1, by_min: [{ min: 600, n: 4, out: 0 }, { min: 720, n: 4, out: 1 }] } };
check('day type: expiry note with the share outside', M.dayTypeNote(accExp, null),
  'Today is a CrudeOil expiry day. The likely range is measured on every kind of day, as only 4 past CrudeOil expiry days could be measured; '
  + 'on those, the final landed outside the range 7% of the time, against 20% if it holds on 8 days in 10.');
check('day type: live adds the figure at the latest time measured', M.dayTypeNote(accExp, 700).endsWith('(at 19:00, 0 of 4).'), true);
check('day type: the session after the CrudeOil options expiry has a note of its own',
  M.dayTypeNote({ today_type: { day_type: 'AFTER_OPT_EXPIRY', sessions: 2, share_pct: null, by_min: [] } }, 600),
  'Today is a post-CrudeOil-options-expiry day. The likely range is measured on every kind of day, as only 2 past post-CrudeOil-options-expiry days could be measured.');
check('day type: gold / silver options expiry note',
  M.dayTypeNote({ today_type: { day_type: 'BULLION_EXPIRY', sessions: 1, share_pct: null, by_min: [] } }, 600),
  'Today is a gold / silver options expiry day. The likely range is measured on every kind of day, as only 1 past gold / silver options expiry day could be measured.');
check('day type: LOW days and older payloads get no note', [M.dayTypeNote({ today_type: null }, 600), M.dayTypeNote({}, 600), M.dayTypeNote(null, 600)], [null, null, null]);
check('day type: no past days of the type', M.dayTypeNote({ today_type: { day_type: 'HIGH', sessions: 0, share_pct: null, by_min: [] } }, 600),
  'Today is a high-event (major macro) day. The likely range is measured on every kind of day, as no past high-event (major macro) days could be measured.');

// Session profile with no qualifying day (17 Nov 2026: winter days cut at 23:30)
const ra0 = { days_used: 0, incomplete_days_excluded: 10, other_season_days_excluded: 17, part_days_excluded: 1,
  us_holidays_excluded: 1 };
check('profile: no qualifying day says why',
  M.profileEmptyNote({ session_end: '23:55', rolling_average: ra0 }),
  'Not enough days yet: the profile needs full sessions that ran to the 23:55 close, and none in this window did '
  + '(10 sessions stopped before the close; 17 days on the 23:30 hours left out; 1 part-day session left out; '
  + '1 US market holiday left out).');
check('profile: no reasons, no brackets',
  M.profileEmptyNote({ session_end: '23:30', rolling_average: { days_used: 0 } }),
  'Not enough days yet: the profile needs full sessions that ran to the 23:30 close, and none in this window did.');
check('profile: payload without a rolling average is empty too',
  M.profileEmptyNote({}), "Not enough days yet: the profile needs full sessions that ran to the day's close, and none in this window did.");
check('profile: one qualifying day is enough to draw', M.profileEmptyNote({ session_end: '23:55', rolling_average: { days_used: 1 } }), null);

// "A typical day has done X% by now" follows each bucket's within-bucket shape, as the projection
// does (lib/mcx_config._bucket_progress). Expected values from Python, winter futures table:
//   _bucket_progress(0, 0.05) 0.155817, (0, 0.2) 0.334, (0, 0.5) 0.6445, (4, 0.3) 0.212, (5, 0.9) 0.919;
//   with no table: (0, 0.3) 0.515723 (0.3 ** 0.55), (3, 0.3) 0.3.
const r6 = v => Math.round(v * 1e6) / 1e6;
const winterFut = [[0.334, 0.559, 0.73, 0.866], [0.169, 0.436, 0.637, 0.808], [0.204, 0.387, 0.613, 0.824],
  [0.198, 0.421, 0.616, 0.793], [0.129, 0.295, 0.473, 0.697], [0.223, 0.454, 0.666, 0.838], [0.21, 0.422, 0.62, 0.794]];
const shp = { knots: [0.2, 0.4, 0.6, 0.8], open_alpha: 0.55, buckets: winterFut, fut_share: [1, 1, 1, 1, 1, 1, 1] };
const shAt = i => M.bucketShape(shp, i);
check('shape: the opening bend before the first knot matches Python', r6(M.bucketProgress(shAt(0), 0.05)), 0.155817);
check('shape: at a knot, the knot', r6(M.bucketProgress(shAt(0), 0.2)), 0.334);
check('shape: between knots, linear (opening bucket)', r6(M.bucketProgress(shAt(0), 0.5)), 0.6445);
check('shape: 17:00-19:30 is back-loaded', r6(M.bucketProgress(shAt(4), 0.3)), 0.212);
check('shape: 19:30-22:00 is front-loaded', r6(M.bucketProgress(shAt(5), 0.9)), 0.919);
check('shape: a bucket ends complete', M.bucketProgress(shAt(6), 1), 1);
const noTable = { knots: [0.2, 0.4, 0.6, 0.8], open_alpha: 0.55, buckets: null, fut_share: null };
check('shape: a season without a table keeps the opening bend', r6(M.bucketProgress(M.bucketShape(noTable, 0), 0.3)), 0.515723);
check('shape: ... and is linear elsewhere', M.bucketShape(noTable, 3), null);
check('shape: an older payload without bucket_shape spreads evenly', [M.bucketShape(undefined, 0), M.bucketProgress(null, 0.3)], [null, 0.3]);

// A winter day with each bucket 1/7 of the median day (shares scaled to 100%)
const edges = [0, 90, 210, 360, 480, 630, 780, 895];
const profile = (sh) => ({
  static_model: { buckets: edges.slice(0, 7).map((s, i) => ({ label: `b${i}`, weight: 1 / 7, start_min: 540 + s, end_min: 540 + edges[i + 1] })) },
  percentiles: { p50: [1, 1, 1, 1, 1, 1, 1], p10: null, p90: null }, rolling_average: { days_used: 20 }, bucket_shape: sh });
const bs = M.profileShares(profile(shp)), bsEven = M.profileShares(profile(undefined));
check('profile: each bucket carries its shape', [bs[0].shape.alpha, bs[4].shape.ys, bs[5].shape.alpha],
  [0.55, [0, 0.129, 0.295, 0.473, 0.697, 1], null]);
check('doneBy: bucket ends are unchanged by the shape', [0, 90, 480, 895].map(m => r2(M.doneBy(bs, m))), [0, 14.29, 57.14, 100]);
// 10:00 IST (60 min, 2/3 of the opening bucket): 0.73 + (0.866 - 0.73) * (2/3 - 0.6) / 0.2 = 0.7753 of it
check('doneBy: 10:00 in the opening burst', r2(M.doneBy(bs, 60)), r2(100 / 7 * (0.73 + 0.136 * (2 / 3 - 0.6) / 0.2)));
check('doneBy: 10:00, evenly (the old reading)', r2(M.doneBy(bsEven, 60)), r2(100 / 7 * 2 / 3));
// 18:00 IST (540 min, 0.4 of 17:00-19:30): 4/7 done before it, plus 0.295 of the bucket
check('doneBy: 18:00, back-loaded bucket below even', [r2(M.doneBy(bs, 540)), r2(M.doneBy(bsEven, 540))],
  [r2(100 / 7 * 4.295), r2(100 / 7 * 4.4)]);
check('doneBy: the whole day after the close', r2(M.doneBy(bs, 2000)), 100);
const pts = M.doneByPoints(bs);
check('doneByPoints: rising, from 09:00 to the close', [pts[0], pts[pts.length - 1], pts.every((m, i) => !i || m > pts[i - 1])], [0, 895, true]);
check('doneByPoints: every knot of every bucket is drawn', [72, 186, 330, 872].map(m => pts.some(p => Math.abs(p - m) < 1e-9)), [true, true, true, true]);
check('doneByPoints: an even bucket is drawn at its ends only', M.doneByPoints(bsEven), [0, 90, 210, 360, 480, 630, 780, 895]);

// Session state
const snap = (o) => Object.assign({ success: true, trading_date: '2026-09-29', session_closed: false }, o);
check('no refresh yet is before the open', M.sessionState(undefined, '2026-09-29'), 'pre');
check('a failed refresh (no snapshot today) is before the open', M.sessionState({ success: false }, '2026-09-29'), 'pre');
check('a snapshot from another day is not today', M.sessionState(snap({ trading_date: '2026-09-28' }), '2026-09-29'), 'pre');
check('open session', M.sessionState(snap(), '2026-09-29'), 'live');
check('closed session', M.sessionState(snap({ session_closed: true }), '2026-09-29'), 'closed');
// Completed days are re-read at the close, then until they reach the closed session (its final row)
const closedSnap = snap({ session_closed: true });
check('re-read completed days', [
  M.homeBehind(snap(), { sessions_through: '2026-09-28' }, false),               // live: no
  M.homeBehind(closedSnap, null, false),                                          // just closed: yes
  M.homeBehind(closedSnap, { sessions_through: '2026-09-28' }, true),             // final row not in yet: yes
  M.homeBehind(closedSnap, { sessions_through: '2026-09-29' }, true),             // final row in: no
  M.homeBehind({ success: false, error: 'No data for today yet.' }, null, false), // no snapshot: no
], [false, true, true, false, false]);

// Measured error at the current minute
const grid = [{ min: 300, p90_abs_pct: 35 }, { min: 330, p90_abs_pct: 32 }, { min: 360, p90_abs_pct: null }, { min: 390, p90_abs_pct: 29 }];
check('interpolates between grid times', r2(M.gridAt(grid, 342, 'p90_abs_pct')), 31.4);
check('skips a time with no figure', r2(M.gridAt(grid, 360, 'p90_abs_pct')), 30.5);
check('holds the first value before the grid', M.gridAt(grid, 100, 'p90_abs_pct'), 35);
check('holds the last value after the grid', M.gridAt(grid, 800, 'p90_abs_pct'), 29);
check('empty grid', M.gridAt([], 300, 'p90_abs_pct'), null);

// Likely range from signed percentiles: the final lies in [P/(1+q90), P/(1+q10)]
const rg = M.likelyRange(13.68, -24.5, 40.9);
check('12:00 today: 10th/90th percentiles −24.5% / +40.9% give ₹9.71–18.12 Cr', [r2(rg.lo), r2(rg.hi)], [9.71, 18.12]);
check('the old size-of-miss method would have topped out at ₹24.8 (for the record)', r2(13.68 / (1 - 0.448)), 24.78);
check('no upper bound when projections have run 95% or more too low', M.likelyRange(15, -96, 20).hi, null);
check('no range without measured percentiles', M.likelyRange(15, null, 20), null);
const fb = M.finalBand(-24.5, 40.9);
check('final landed 29% below to 32% above the projection', [Math.round(fb.below), Math.round(fb.above)], [29, 32]);
check('range text', M.rangePct(-fb.below, fb.above), '−29% to +32%');
check('early in the day both ends can be below the projection', M.rangePct(-60.2, -10.6), '−60% to −11%');
check('in words, straddling', M.bandWords(fb), 'between 29% below and 32% above');
check('in words, all below', M.bandWords({ below: 60.2, above: -10.6 }), 'between 60% and 11% below');
check('in words, all above', M.bandWords({ below: -3, above: 12 }), 'between 3% and 12% above');

// Headline: claims only what the whole range supports
const avgs = [10, 11, 12, 13, 11.5, 10.5].map((value, i) => ({ key: ['d5', 'd10', 'd20', 'd45', 'qtd', 'fytd'][i], value }));
check('above every average only when the low end clears them all',
  M.headlineLive(16, { lo: 13.5, hi: 20, p90: 20 }, avgs, 60), 'Today is on course for about ₹16.00 Cr, above every recent average.');
check('hedged when the low end does not clear them',
  M.headlineLive(16, { lo: 12, hi: 23, p90: 30 }, avgs, 39), 'Today is tracking towards ₹16.00 Cr, but it is early: the likely range is ₹12.0 to ₹23.0 Cr.');
check('no "early" once half the session is gone',
  M.headlineLive(16, { lo: 12, hi: 23, p90: 30 }, avgs, 60), 'Today is tracking towards ₹16.00 Cr; the likely range is ₹12.0 to ₹23.0 Cr.');
check('below every average only when the high end is below them all',
  M.headlineLive(7, { lo: 6, hi: 8.5, p90: 15 }, avgs, 70), 'Today is on course for about ₹7.00 Cr, below every recent average.');
check('while the measured range loads, no claim about it',
  M.headlineLive(16, null, avgs, 30, true), 'Today is tracking towards ₹16.00 Cr.');
check('before 09:30 there is no range to lean on',
  M.headlineLive(16, null, avgs, 2), 'Today is tracking towards ₹16.00 Cr, but it is too early to say how far to trust that.');

// Where the rest of the day comes from (under the booked bar)
check('before 17:00 the rest comes mostly in the evening', M.bookedNote(15.32, 5.28, 342),
  'The other ₹10.04 Cr is expected later, mostly in the evening hours (17:00 to the close), when trading is usually heaviest.');
check('from 17:00, before the close', M.bookedNote(12, 11.2, 760), 'The other ₹0.80 Cr is expected before the close.');
check('nothing left to book', M.bookedNote(12, 12, 860), '');

// A figure against an average: firm only when the average lies outside today's likely range
check('inside the range: not firm', M.vsAvg(11.41, 11.99, { lo: 9.1, hi: 14.9 }), { dir: 'down', pct: pct2(11.41, 11.99), firm: false });
check('above the high end: firm', M.vsAvg(11.41, 15.2, { lo: 9.1, hi: 14.9 }).firm, true);
check('no upper bound: nothing above is firm', M.vsAvg(11.41, 30, { lo: 9.1, hi: null }).firm, false);
check('a final figure has no range, so always firm', M.vsAvg(14.53, 11.99, null), { dir: 'up', pct: pct2(14.53, 11.99), firm: true });
check('level within half a percent', M.vsAvg(12.03, 12, null).dir, 'level');

// The ladder's takeaway, on 29 Sep at 14:57 (projection ₹11.41 Cr, likely ₹9.1–14.9)
const L = vals => vals.map((value, i) => ({ key: ['d5', 'd10', 'd20', 'd45', 'qtd', 'fytd'][i], n: [5, 10, 20, 45, 64, 128][i], value, period: ['', '', '', '', 'Q2 FY27', 'FY27'][i] }));
const six = L([14.88, 14.52, 13.12, 11.99, 11.25, 10.67]);
check('mixed, all inside the range', M.ladderTakeaway('Today’s projection of ₹11.41 Cr', 11.41, { lo: 9.1, hi: 14.9 }, six),
  'Today’s projection of ₹11.41 Cr is below the 5-day, 10-day, 20-day and 45-day averages and above the Q2 FY27 and FY27 averages so far. '
  + 'Its likely range (₹9.1 to ₹14.9 Cr) takes in all six, so any of these comparisons could still go the other way by the close.');
check('some outside the range', M.ladderTakeaway('Today’s projection of ₹11.41 Cr', 11.41, { lo: 10.9, hi: 14.0 }, six),
  'Today’s projection of ₹11.41 Cr is below the 5-day, 10-day, 20-day and 45-day averages and above the Q2 FY27 and FY27 averages so far. '
  + 'Its likely range (₹10.9 to ₹14.0 Cr) takes in the 20-day, 45-day and Q2 FY27 averages so far, so those comparisons could still go the other way by the close.');
check('above every average, holding across the range', M.ladderTakeaway('Today’s projection of ₹17.00 Cr', 17, { lo: 15.2, hi: 21 }, six),
  'Today’s projection of ₹17.00 Cr is above every average. That holds across its likely range of ₹15.2 to ₹21.0 Cr.');
check('a past session, no range', M.ladderTakeaway('Monday’s ₹14.53 Cr', 14.53, null, six, true),
  'Monday’s ₹14.53 Cr was below the 5-day average, level with the 10-day average and above the 20-day, 45-day, Q2 FY27 and FY27 averages so far.');
check('level named on its own', M.ladderTakeaway('Today’s ₹12.00 Cr', 12, null, L([14, 13, 12.02, 11, 10, 9])),
  'Today’s ₹12.00 Cr is below the 5-day and 10-day averages, level with the 20-day average and above the 45-day, Q2 FY27 and FY27 averages so far.');
check('a window with no days yet is skipped', M.ladderTakeaway('Today’s ₹12.00 Cr', 12, null, L([14, 13, 12.5, 11, null, 9])),
  'Today’s ₹12.00 Cr is below the 5-day, 10-day and 20-day averages and above the 45-day and FY27 averages so far.');

// A day against its previous 45 days
const prev45 = Array.from({ length: 45 }, (_, i) => ({ date: `2026-07-${String((i % 28) + 1).padStart(2, '0')}`, total: 12 }));
check('above the previous 45-day average', M.vsPrev45(14.53, prev45).text, '21% above its previous 45-day average');
check('level within half a percent', M.vsPrev45(12.04, prev45).text, 'level with its previous 45-day average');
check('needs 45 days', M.vsPrev45(14, prev45.slice(1)), null);
check('rank among the last 60', M.rankText(16.9, [10, 12, 17, 16.9, 11].concat(Array(55).fill(9))), 'the second-best day of the last 60');
check('no rank outside the top five', M.rankText(10, [11, 12, 13, 14, 15, 16, 10]), null);

// Takeaway over the six averages
const A = vals => vals.map((value, i) => ({ key: ['d5', 'd10', 'd20', 'd45', 'qtd', 'fytd'][i], n: [5, 10, 20, 45, 64, 128][i], value, period: i === 5 ? 'FY27' : 'Q2 FY27' }));
check('shorter windows higher', M.takeaway(A([14.88, 14.52, 13.12, 11.99, 11.25, 10.67])),
  'The shorter the window, the higher the average: the last 5 days averaged ₹14.88 Cr, 39% above the FY27 average so far.');
check('shorter windows lower', M.takeaway(A([8, 9, 10, 11, 11.5, 12])),
  'The shorter the window, the lower the average: the last 5 days averaged ₹8.00 Cr, 33% below the FY27 average so far.');
check('mixed order names the strongest window, not an ordering', M.takeaway(A([14.5, 14.9, 13, 12, 11, 10.67])),
  'Recent days are running well above the longer averages: the last 10 averaged ₹14.90 Cr, 40% above the FY27 average so far.');
check('close to the year', M.takeaway(A([10.7, 10.6, 10.75, 10.65, 10.7, 10.67])), 'Recent days are running close to the FY27 average so far of ₹10.67 Cr.');
check('no sentence without the year', M.takeaway(A([10, 11, 12, 13, 14, null])), '');

// What each average is compared with
check('N-day window', M.change({ key: 'd5', n: 5, value: 14.88, chg_pct: 5.04, prev: { value: 14.16 } }), { dir: 'up', pct: 5.04, vs: '5 days before' });
check('quarter vs the whole previous quarter', M.change({ key: 'qtd', n: 64, chg_pct: -2, prev: { label: 'Q1 FY27' } }), { dir: 'down', pct: 2, vs: 'all of Q1 FY27' });
check('level', M.change({ key: 'd10', n: 10, chg_pct: 0.3, prev: {} }).dir, 'level');
check('no change shown under 5 days', M.change({ key: 'qtd', n: 3, chg_pct: 12, prev: { label: 'Q2 FY27' } }), null);

// Label spacing
const sp = M.spread([{ y: 100, s: 'a' }, { y: 104, s: 'b' }, { y: 106, s: 'c' }], 15, 0, 400).map(x => x.y);
check('labels pushed at least 15 px apart', sp, [100, 115, 130]);
check('pulled back inside the bottom edge', M.spread([{ y: 390, s: 'a' }, { y: 395, s: 'b' }], 15, 0, 400).map(x => x.y), [385, 400]);
check('nice ticks', M.niceTicks(21.7, 6), [0, 5, 10, 15, 20]);
check('nice ticks across zero', M.niceTicks(40, 6, -30), [-20, 0, 20, 40]);

// Rolling averages move with the data (the old 45-day line was one flat value)
const rows = [1, 2, 3, 4, 5, 6].map(t => ({ total: t }));
check('rolling 3-day mean, empty until 3 rows exist', M.rolling(rows, 3), [null, null, 2, 3, 4, 5]);
check('a special session (Muhurat) is never the headline day',
  M.typicalDays([{ total: 14 }, { total: 1, special: 'Muhurat' }]).map(x => x.total), [14]);
check('a special session (Muhurat) is skipped by the rolling mean',
  M.rolling([...rows.slice(0, 4), { total: 0.5, special: 'Muhurat' }, ...rows.slice(4)], 3), [null, null, 2, 3, 3, 4, 5]);

// ── Worth a look: rows, order, the limit and what is left over ──
const link = (id, key, answer, was, d) => ({ id, key, answer, was: was || null, d: d || {} });
const chain = (o = {}) => { const links = [link('revenue', 'RISING', 'Yes', o.rev, { up: o.up !== false }), link('profit', 'YES', 'Yes'), link('value', o.vk || 'YES', o.vk === 'NOT_QUITE' ? 'Not quite' : 'Yes', o.val, { key: o.vk || 'YES', price: 4000, fair: 4200, bull: 4500, ...o.vd }), link('price', o.price || 'NORMAL', 'Yes', o.pr, { room: 1.2, level: 4098.8 })];
  return { links, by: Object.fromEntries(links.map(l => [l.id, l])) }; };
const W = (answer, date) => ({ answer, date });
const day = (date, ...kinds) => ({ date, kinds });
const rowsOf = l => l.rows.map(r => `${r.tag} | ${r.text}`);
const wk = { dates: [day('2026-12-25', 'closed'), day('2026-12-28', 'silver_expiry')], uncovered_year: null };
let lk = M.lookOf(chain({ val: W('Not quite', '2026-12-21'), pr: W('Barely', '2026-12-21') }), 11, wk, '2026-12-23');
check('look: changes first, then dates', rowsOf(lk), ['Value changed | Now “Yes”, was “Not quite” on 21 Dec', 'Price changed | Now “Yes”, was “Barely” on 21 Dec',
  'Fri 25 Dec | MCX is closed all day', 'Mon 28 Dec | Silver options expire']);
check('look: a change links to its own page and carries the question; a date has no link', lk.rows.slice(1, 3).map(r => [r.href, r.q || null]), [['#/signals/overview', 'Is there room before it is stretched?'], [null, null]]);
check('look: nothing to flag', M.lookOf(chain(), 11, { dates: [], uncovered_year: null }, '2026-08-05'), { rows: [], rest: [] });
check('look: just short of stretched', rowsOf(M.lookOf(chain({ price: 'NEAR' }), null, null, '2026-12-23')), ['Price | 1.2% below ₹4,099, where it counts as stretched']);
check('look: a price that just moved there is said once', rowsOf(M.lookOf(chain({ price: 'NEAR', pr: W('No', '2026-12-21') }), null, null, '2026-12-23')).length, 1);
check('look: Value close to a worse answer, not yet changed', [['YES', { fair: 4014.95 }], ['NOT_QUITE', { fair: 3900, bull: 4060 }]].map(([vk, vd]) => rowsOf(M.lookOf(chain({ vk, vd }), null, null, 'x'))), [
  ['Value | The price is 0.4% below ₹4,015; above that the answer turns to “Not quite”'], ['Value | The price is 1.5% below ₹4,060; above that the answer turns to “No”']]);
check('look: a Value that changed and could change back is one row', rowsOf(M.lookOf(chain({ val: W('Not quite', '2026-12-21'), vd: { fair: 4014.95 } }), null, null, 'x')),
  ['Value changed | Now “Yes”, was “Not quite” on 21 Dec. Turns to “Not quite” above ₹4,015, 0.4% away']);
const VN = MCX.signalsModel.valueNear, vd = (key, fair, bull) => VN({ key, price: 4000, fair, bull });
check('value near: just under 2% counts, more does not; nothing below No', [!!vd('YES', 4079, 4500), vd('YES', 4081, 4500), vd('NO', 3600, 3800), VN(null)], [true, null, null, null]);
check('value near: with no room for Not quite, the next answer is No', vd('YES', 4040, 4020).next, 'No');
check('look: the trend turns within 5 sessions, not 6, and says which way', [5, 6, 1].map(n => rowsOf(M.lookOf(chain({ up: n !== 1 }), n, null, 'x'))), [
  ['Revenue | The 45-day trend turns down in about 5 trading days at the pace of the last 10'], [], ['Revenue | The 45-day trend turns up in about 1 trading day at the pace of the last 10']]);
const end = { dates: [day('2026-12-29', 'silver_expiry'), day('2026-12-30', 'crude_expiry'), day('2026-12-31', 'gold_expiry', 'quarter_end'), day('2027-01-01', 'us_holiday')], uncovered_year: 2027 };
lk = M.lookOf(chain({ val: W('No', '2026-12-28'), pr: W('No', '2026-12-28') }), 3, end, '2026-12-29');
check('look: five rows at most, the calendar warning kept, later dates left over', [lk.rows.map(r => r.tag), lk.rest.map(r => r.tag)],
  [['Value changed', 'Price changed', 'Revenue', 'Tue 29 Dec', 'Calendar'].map(t => (t === 'Tue 29 Dec' ? 'Today' : t)), ['Wed 30 Dec', 'Thu 31 Dec', 'Fri 1 Jan']]);
check('look: the most rows that are not dates is five', M.lookOf(chain({ rev: W('No', '2026-12-28'), val: W('No', '2026-12-28'), pr: W('No', '2026-12-28'), price: 'NEAR' }), 3, end, 'x').rows.map(r => r.kind),
  ['changed', 'changed', 'changed', 'close', 'gap']);
check('look: without the chain, the dates still show', rowsOf(M.lookOf(MCX.signalsModel.chainOf({}), null, wk, '2026-12-23')).length, 2);
check('dates in words', [day('2026-12-31', 'gold_expiry', 'quarter_end'), day('2026-01-01', 'morning_only'), day('2026-11-26', 'us_holiday'), day('2026-11-10', 'evening_only'), day('x', 'gold_expiry', 'silver_expiry'),
  { date: '2026-11-08', kinds: ['special'], special: 'Muhurat trading' }].map(M.aheadText),
  ['Last trading day of the quarter. Gold options expire', 'MCX closes at 17:00: no evening session', 'US markets are closed, so the evening is usually quiet',
   'MCX opens at 17:00: the morning session is closed', 'Gold and silver options expire', 'Special MCX session: Muhurat trading']);

console.log(failed ? `\n${failed} FAILED` : '\nAll Today model tests passed.');
process.exit(failed ? 1 : 0);
