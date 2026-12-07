"""Time-ordered, prospective SMC research. No connection to order execution."""

from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from statistics import fmean

from xgb_reversal import _fit, _predict


MINUTE = 60_000
FRAMES = (1, 3, 5)
CANDIDATE_WINDOW = 100
HOLD = 60 * MINUTE
REPLAY_BARS = {1: 4800, 3: 2400, 5: 2400}
RETRAIN = 30 * MINUTE
HISTORY = 30 * 1440 * MINUTE
FLOW_ONLY = {'cvd', 'absorb', 'range'}


def entry_time(at):
    return (at // MINUTE + 1) * MINUTE


def outcome(plan, minutes, cutoff, cost):
    """Evaluate one limit plan from the next full minute, with unknown order excluded."""
    start = entry_time(plan['at'])
    deadline = start + HOLD
    if deadline > cutoff:
        return None
    expires = start + 3 * plan['tf'] * MINUTE
    side, limit, tp, sl = (plan[key] for key in ('side', 'lim', 'tp', 'sl'))
    entry = None
    for stamp in range(start, deadline, MINUTE):
        if stamp >= expires and entry is None:
            return 'unfilled', None, stamp, None, 0.0
        bar = minutes.get(stamp)
        end = stamp + MINUTE
        if bar is None:
            return 'gap', entry, end, None, None
        favorable, adverse = (bar['h'], bar['l']) if side == 1 else (bar['l'], bar['h'])
        opened = bar['o']
        tp_hit, sl_hit = side * (favorable - tp) >= 0, side * (adverse - sl) <= 0
        if entry is None:
            if side * (adverse - limit) >= 0:
                continue
            at_open = side * (opened - limit) < 0
            if at_open and side * (opened - sl) <= 0:
                return 'invalid_entry', None, end, None, 0.0
            entry = opened if at_open else limit
            if not at_open and tp_hit:
                return 'ambiguous', entry, end, None, None
            opened = entry
        if side * (opened - sl) <= 0:
            status, exit_price = 'SL', opened
        elif side * (opened - tp) >= 0:
            status, exit_price = 'TP', tp
        elif tp_hit and sl_hit:
            return 'ambiguous', entry, end, None, None
        elif sl_hit or tp_hit:
            status, exit_price = ('SL', sl) if sl_hit else ('TP', tp)
        elif end == deadline:
            status, exit_price = 'timeout', bar['c']
        else:
            continue
        return status, entry, end, exit_price, side * (exit_price / entry - 1) - cost


def features(rows, tf, at, plans, strategies, thresholds, *, with_flow):
    stamp = rows[-1]['s']
    bar = rows[-1]
    recent = rows[-20:-1]
    relative_volume = bar['v'] / max(fmean(r['v'] for r in recent), 1e-12)
    for d in plans:
        strategy, side = d['strategy'], d['side']
        if not with_flow and strategy in FLOW_ONLY:
            continue
        if with_flow and d['coverage'] < 2:
            continue
        x = list(d['x'][1:])
        if not with_flow:
            x[0] = d['price_structure'] / 25
            x[3:9] = [0.0] * 6
        limit, tp, sl = d['limit'], d['tp'], d['sl']
        risk, reward = side * (limit - sl) / limit, side * (tp - limit) / limit
        point = x + [side, risk, reward, abs(d['ref'] - limit) / limit,
                     side * (bar['c'] / rows[-6]['c'] - 1), min(relative_volume, 8),
                     side * (bar['c'] - bar['o']) / max(bar['h'] - bar['l'], 1e-12)]
        point.extend(float(k == strategy) for k in strategies)
        score = d['score'] if with_flow else d['price_score']
        yield dict(s=stamp, tf=tf, at=at, strategy=strategy, side=side,
                   tier='flow' if with_flow else 'price', x=point, score=score,
                   baseline=int(score >= thresholds[with_flow]), ref=d['ref'], lim=limit, tp=tp, sl=sl)


def _orders(points):
    result = []
    for column in range(len(points[0])):
        order = sorted(range(len(points)), key=lambda i: points[i][column])
        ordered = [points[i][column] for i in order]
        result.append((order[:-1], [(a + b) / 2 if a < b else None for a, b in zip(ordered, ordered[1:])]))
    return result


def _distinct(rows):
    return len({r['at'] for r in rows})


def _weights(rows):
    counts = Counter(r['at'] for r in rows)
    return [1 / counts[r['at']] for r in rows]


def _probability(model, bins, point):
    raw = _predict(model, point, classifier=True)
    index = sum(raw >= boundary for boundary in bins[0])
    return (*bins[1][index], raw)


def _pick(rows, model, bins, cost):
    ranked = []
    for row in rows:
        probability, count, raw = _probability(model, bins, row['x'])
        limit, side = row['lim'], row['side']
        risk, reward = side * (limit - row['sl']) / limit, side * (row['tp'] - limit) / limit
        edge = probability * reward - (1 - probability) * risk - cost
        if edge > 0:
            ranked.append((edge, raw, probability, count, row))
    ranked.sort(key=lambda item: item[:2], reverse=True)
    if not ranked:
        return None
    edge, _, probability, count, row = ranked[0]
    # Abstain when opposite sides are indistinguishable within 1 basis point.
    if any(other['side'] != row['side'] and edge - value < .0001 for value, _, _, _, other in ranked[1:]):
        return None
    return row, probability, count


def _summary(rows):
    filled = [r for r in rows if r['net'] is not None and r['entry'] is not None]
    resolved = [r for r in rows if r['net'] is not None]
    return dict(signals=len(rows), filled=len(filled), excluded=sum(r['status'] in ('gap','ambiguous') for r in rows),
                hits=sum(r['status'] == 'TP' for r in filled),
                wins=sum(r['net'] > 0 for r in filled),
                net=fmean(r['net'] for r in resolved) if resolved else None)


def _test(rows, choose):
    groups = defaultdict(list)
    for row in rows:
        groups[row['at']].append(row)
    selected, next_at = [], 0
    for at, alternatives in sorted(groups.items()):
        if at < next_at:
            continue
        row = choose(alternatives)
        if row is not None:
            selected.append(row)
            next_at = entry_time(at) + HOLD
    return _summary(selected)


def train(rows, cost):
    """Fit, calibrate, then test on three disjoint chronological blocks."""
    stamps = sorted({r['at'] for r in rows})
    report = dict(ready=False, observed=len(stamps), train=0, calibration=0, test=0,
                  reason='학습·보정·검증 표본 수집 중')
    if len(stamps) < 160:
        return None, report
    calibration_start, test_start = stamps[len(stamps) * 55 // 100], stamps[len(stamps) * 75 // 100]
    eligible = lambda row: row['net'] is not None
    purged = lambda row, boundary: entry_time(row['at']) + HOLD <= boundary
    fitting = [r for r in rows if eligible(r) and purged(r, calibration_start)]
    calibration = [r for r in rows if eligible(r) and calibration_start <= r['at'] < test_start and purged(r, test_start)]
    testing = [r for r in rows if r['at'] >= test_start]
    report.update(train=_distinct(fitting), calibration=_distinct(calibration), test=_distinct(testing))
    if report['train'] < 72 or report['calibration'] < 30 or report['test'] < 40:
        return None, report
    labels = [float(r['status'] == 'TP') for r in fitting]
    if min(len({r['at'] for r,y in zip(fitting,labels) if y == value}) for value in (0,1)) < 12:
        report['reason'] = 'TP·미도달 학습 표본 부족'
        return None, report
    points = [r['x'] for r in fitting]
    model = _fit(points, labels, _orders(points), classifier=True, weights=_weights(fitting))
    ranked = sorted((_predict(model, r['x'], classifier=True), r['status'] == 'TP', r['at'], w)
                    for r,w in zip(calibration,_weights(calibration)))
    boundaries = sorted({ranked[len(ranked) * i // 3][0] for i in (1, 2)} - {ranked[0][0]})
    while boundaries:
        values = [[(hit,at,w) for score,hit,at,w in ranked if sum(score >= point for point in boundaries) == i]
                  for i in range(len(boundaries) + 1)]
        counts = [len({at for _,at,_ in group}) for group in values]
        if min(counts) >= 12:
            break
        thin = counts.index(min(counts))
        del boundaries[min(thin,len(boundaries)-1)]
    if not boundaries:
        report['reason'] = '확률 보정 구간의 독립 표본 부족'
        return None, report
    bins = (boundaries, [(sum(y*w for y,_,w in group)/sum(w for _,_,w in group), n)
                         for group,n in zip(values,counts)])
    def choose(group):
        prediction = _pick(group, model, bins, cost)
        return prediction[0] if prediction else None
    def baseline(group):
        return max((r for r in group if r['baseline']), key=lambda r: (r['score'], r['strategy'], r['side']), default=None)

    trial, prior = _test(testing, choose), _test(testing, baseline)
    report.update(ml=trial, baseline=prior)
    if trial['filled'] < 12 or prior['filled'] < 12:
        report['reason'] = '독립 비교 체결 12건 필요'
    elif trial['net'] <= 0 or trial['net'] <= prior['net']:
        report['reason'] = '비용 차감 평균 손익에서 기존 점수 우위 미확인'
    else:
        report.update(ready=True, reason='독립 비교 기준 통과')
        return (model, bins), report
    return None, report


def _read_minutes(db, first, end):
    return {r['s']: r for r in db.execute('SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s>=? AND s<?', (first, end))}


class Research:
    def __init__(self, db, path, setups, strategies, cost):
        self.db, self.path, self.setups = db, Path(path).resolve(), setups
        self.storage = self.path.with_name(self.path.stem + '-smc-ml.sqlite3')
        if not any(row[1] == 'smcresearch' for row in db.execute('PRAGMA database_list')):
            db.execute('ATTACH DATABASE ? AS smcresearch', (str(self.storage),))
            db.execute('PRAGMA smcresearch.journal_mode=WAL')
        self.strategies, self.cost = tuple(strategies), cost
        self.models, self.reports, self.frames = {}, {}, {}
        self.at = None
        self.error = ''
        db.executescript('''CREATE TABLE IF NOT EXISTS smcresearch.smc_ml_plan(
            s INTEGER, tf INTEGER, at INTEGER, strategy TEXT, side INTEGER, tier TEXT,
            x TEXT, score INTEGER, baseline INTEGER, ref REAL, lim REAL, tp REAL, sl REAL,
            selected INTEGER, p REAL, calibration_n INTEGER, status TEXT, entry REAL,
            closed INTEGER, exit REAL, net REAL, PRIMARY KEY(s,tf,strategy,side,tier));
            CREATE INDEX IF NOT EXISTS smcresearch.smc_ml_due ON smc_ml_plan(status,at);
            CREATE INDEX IF NOT EXISTS smcresearch.smc_ml_signals ON smc_ml_plan(selected,tf,s);
            CREATE TABLE IF NOT EXISTS smcresearch.smc_ml_scan(tf INTEGER PRIMARY KEY,s INTEGER);''')

    def fit(self, t, thresholds):
        """Read historical data in a background thread. Only confirmed prices in replay."""
        end = (t - 16000) // MINUTE * MINUTE
        with closing(sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True, timeout=4)) as db:
            db.row_factory = sqlite3.Row
            db.execute('ATTACH DATABASE ? AS smcresearch',(self.storage.as_uri()+'?mode=ro',))
            bars = {tf: [dict(r,flow_ok=0,imb=None) for r in reversed(db.execute('''SELECT s,o,h,l,c,v FROM candles
                      WHERE tf=? AND s<? ORDER BY s DESC LIMIT ?''',
                      (tf, end // (tf * MINUTE) * tf * MINUTE, REPLAY_BARS[tf])).fetchall())]
                    for tf in FRAMES}
            first = min((rows[0]['s'] for rows in bars.values() if rows), default=end)
            prices = _read_minutes(db, first, end)
            prospect = [dict(r, x=json.loads(r['x'])) for r in db.execute('''SELECT * FROM smcresearch.smc_ml_plan
                         WHERE at>=? AND at<? AND closed IS NOT NULL ORDER BY at''',
                         (t-HISTORY, end-HOLD))]
        models, reports = {}, {}
        for tf, series in bars.items():
            step = tf * MINUTE
            historical, segment = [], 0
            for i, bar in enumerate(series):
                if i and bar['s'] != series[i-1]['s'] + step:
                    segment = i
                at = bar['s'] + step + 16000
                if i - segment < 29 or entry_time(at) + HOLD > end:
                    continue
                window = series[max(segment, i-CANDIDATE_WINDOW+1):i+1]
                plans = self.setups(window, tf)
                for plan in features(window, tf, at, plans, self.strategies, thresholds, with_flow=False):
                    result = outcome(plan, prices, end, self.cost)
                    plan.update(zip(('status','entry','closed','exit','net'),result))
                    historical.append(plan)
            for tier in ('price','flow'):
                observed = [r for r in prospect if r['tf'] == tf and r['tier'] == tier]
                if tier == 'price':
                    recorded = {r['s'] for r in observed}
                    observed.extend(r for r in historical if r['s'] not in recorded)
                key = (tf,tier)
                models[key], reports[key] = train(observed, self.cost)
        return models, reports

    def capture(self, rows, tf, at, plans, thresholds):
        stamp = rows[-1]['s']
        # An observation outside the first following minute is not a live candidate.
        if at >= stamp + (tf+1)*MINUTE:
            return None
        if not self.db.execute('''INSERT INTO smcresearch.smc_ml_scan VALUES(?,?) ON CONFLICT(tf) DO UPDATE
                                  SET s=excluded.s WHERE excluded.s>smc_ml_scan.s''', (tf,stamp)).rowcount:
            return None
        options, candidates = [], []
        for with_flow in (False, True):
            batch = list(features(rows, tf, at, plans, self.strategies, thresholds, with_flow=with_flow))
            options.extend(batch)
            model = self.models.get((tf,'flow' if with_flow else 'price'))
            if batch and model:
                candidates.append((batch, model))
        # Prefer a verified flow model when applicable. Its abstention is meaningful.
        pick = None
        if candidates:
            batch, (model, bins) = candidates[-1]
            pick = _pick(batch, model, bins, self.cost)
        if pick and self.db.execute('SELECT 1 FROM smcresearch.smc_ml_plan WHERE tf=? AND selected=1 AND at>? LIMIT 1',
                                    (tf,at-HOLD-MINUTE)).fetchone():
            pick = None
            reason = '중복 평가 방지 · 시간봉당 한 건'
        elif pick:
            reason = '기계학습 연구 신호'
        elif not options:
            reason = '새 SMC 구조 후보 없음'
        elif not candidates:
            reason = '해당 자료의 독립 검증 통과 모델 대기'
        else:
            reason = '손익 기준 또는 방향 우위 미충족'
        self.frames[tf] = dict(s=stamp, side=pick[0]['side'] if pick else 0, candidates=len(options), reason=reason)
        for plan in options:
            selected = bool(pick and plan is pick[0])
            self.db.execute('''INSERT OR IGNORE INTO smcresearch.smc_ml_plan VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                            (plan['s'],tf,at,plan['strategy'],plan['side'],plan['tier'],json.dumps(plan['x']),
                             plan['score'],plan['baseline'],plan['ref'],plan['lim'],plan['tp'],plan['sl'],
                             int(selected),pick[1] if selected else None,pick[2] if selected else None,
                             'waiting',None,None,None,None))
        return dict(pick[0], p=pick[1], calibration_n=pick[2]) if pick else None

    def settle(self, t):
        end = (t-16000)//MINUTE*MINUTE
        pending = [dict(r) for r in self.db.execute('''SELECT * FROM smcresearch.smc_ml_plan
                   WHERE status='waiting' AND at<? ORDER BY at LIMIT 800''', (end-HOLD,))]
        if not pending:
            return
        prices = _read_minutes(self.db, entry_time(pending[0]['at']), min(end, entry_time(pending[-1]['at'])+HOLD))
        for plan in pending:
            result = outcome(plan,prices,end,self.cost)
            self.db.execute('''UPDATE smcresearch.smc_ml_plan SET status=?,entry=?,closed=?,exit=?,net=?
                               WHERE s=? AND tf=? AND strategy=? AND side=? AND tier=?''',
                            (*result,plan['s'],plan['tf'],plan['strategy'],plan['side'],plan['tier']))

    def chart(self, tf, first, end):
        return [dict(r) for r in self.db.execute('''SELECT 'smc_ml' AS engine,s,tf,side,strategy,
                p,lim,tp,sl,entry,status,closed,exit FROM smcresearch.smc_ml_plan WHERE selected=1 AND tf=?
                AND s>=? AND s<? ORDER BY s''', (tf,first,end))]

    def state(self, t):
        recent = [dict(r) for r in self.db.execute('''SELECT s,tf,side,tier,strategy,p,calibration_n,
                  lim,tp,sl,entry,status,closed,exit,net FROM smcresearch.smc_ml_plan WHERE selected=1 ORDER BY s DESC LIMIT 30''')]
        groups = defaultdict(list)
        for r in self.db.execute('''SELECT tf,strategy,side,status,entry,net FROM smcresearch.smc_ml_plan
                                    WHERE selected=1 AND s>=?''', (t-HISTORY,)):
            groups[r['strategy'],r['tf'],r['side']].append(r)
        return dict(at=self.at,error=self.error,frames=self.frames,recent=recent,
                    models={tf:{tier:self.reports.get((tf,tier)) for tier in ('price','flow')} for tf in FRAMES},
                    stats=[dict(strategy=k[0],tf=k[1],side=k[2],**_summary(v)) for k,v in sorted(groups.items())])
