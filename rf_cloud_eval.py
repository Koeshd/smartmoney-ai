"""Compare RF signals with two fixed, zero-fee cloud policies."""

from bisect import bisect_right
from contextlib import closing
from math import isfinite
import json

import flow_cloud
from operations import MINUTE, WEEK, evaluate, signal_id, summary


FRAMES = (1, 3, 5)
BONUS_POINTS = .03
COOLDOWN_BARS = 10
MAX_CLOUD_AGE_BARS = 2
KEY = 'ops_rf_cloud:'


def cloud_points(db, tf, rows, first, *, external=None):
    if not rows:
        return []
    flows = dict((row[0], dict(zip(('buy','sell','cluster_buy','cluster_sell','oi','imb'), row[1:])))
                 for row in db.execute("""
        SELECT s,buy,sell,cluster_buy,cluster_sell,oi,imb FROM flow1200
        WHERE tf=? AND s BETWEEN ? AND ? AND status IN ('ok','anchored_open')
        """, (tf, rows[0]['s'], rows[-1]['s'])))
    if external is None:
        external = flow_cloud.external_history(db)
    return flow_cloud.build(rows,tf*MINUTE,flows,external,first=first)['points']


def observation(tf, trial, at, cloud):
    stamp, side = trial['s'], trial['side']
    step = tf*MINUTE
    if not stamp+step<=at:
        raise ValueError('RF 구름 평가 시각')
    if cloud is not None:
        source, _, _, direction = cloud
        # The shifted point is a future display, with evidence supplied by a closed earlier bar.
        valid = (source+step<=at and 0<=stamp-source<=MAX_CLOUD_AGE_BARS*step
                 and direction in (-1,0,1))
        cloud = dict(s=source, side=direction, projected=source+flow_cloud.LEAD_BARS*step) if valid else None
    base, score, threshold=trial['base'],trial['score'],trial['threshold']
    if (side not in (-1,1) or type(base) is not bool or not isfinite(score)
            or not isfinite(threshold) or not 0<=score<=1 or not 0<=threshold<=1):
        raise ValueError('RF 구름 평가 후보')
    match=cloud is not None and cloud['side']==side
    extra=trial['bonus_candidate'] and score < threshold <= score+BONUS_POINTS+1e-12
    return dict(id=signal_id('rf',stamp,tf,side),s=stamp,tf=tf,side=side,at=at,
                cloud=cloud,base=base,bonus=base or bool(match and extra),filter=base and match)


def capture(db,tf,rows,trial,at):
    if trial is None or not rows or trial['s']!=rows[-1]['s'] or tf not in FRAMES:
        return
    stamp=trial['s']
    # Called before looking at later price outcomes. Only use flow already in the live DB.
    points=cloud_points(db,tf,rows,stamp-MAX_CLOUD_AGE_BARS*tf*MINUTE)
    record=observation(tf,trial,at,points[-1] if points else None)
    db.execute('INSERT OR IGNORE INTO meta922(k,v) VALUES(?,?)',
               (f'{KEY}{stamp:013d}:{tf}:{record["side"]}',json.dumps(record,separators=(',',':'))))
    return record


def _metrics(outcomes):
    result=summary(outcomes)
    count=result['evaluated']
    wins=sum(row.get('gross',0)>0 for row in outcomes)
    result.update(signals=result.pop('candidates'),win=wins/count if count else None)
    return result


def summarize(records,prices,end,*,since,through,source='live'):
    records=sorted((record for record in records if since<=record['at']<=through),
                   key=lambda record:(record['at'],record['tf'],record['side']))
    start=max(since,records[0]['at']) if records else since
    # Leave an identical 15-minute embargo at the end of each independent period.
    split=(start+through)//(2*MINUTE)*MINUTE
    periods={'all':(start,through,end),'earlier':(start,split-1,min(split,end)),
             'later':(split,through,end)}
    rows=[]
    for tf in FRAMES:
        for side in (1,-1):
            candidates=[record for record in records if record['tf']==tf and record['side']==side]
            cooldown=tf*MINUTE*COOLDOWN_BARS
            seen=None
            classified=[]
            for record in candidates:
                bonus=record['bonus'] and (seen is None or record['s']-seen>=cooldown)
                if bonus:
                    seen=record['s']
                classified.append((record,bonus))
            for period,(pstart,pstop,pend) in periods.items():
                scoped=[(record,bonus) for record,bonus in classified if pstart<=record['at']<=pstop]
                outcomes={strategy:[] for strategy in ('baseline','bonus','filter')}
                for record,bonus in scoped:
                    if not (record['base'] or bonus or record['filter']):
                        continue
                    result=evaluate(record,prices,pend)
                    if record['base']:outcomes['baseline'].append(result)
                    if bonus:outcomes['bonus'].append(result)
                    if record['filter']:outcomes['filter'].append(result)
                rows.append(dict(tf=tf,side=side,period=period,candidates=len(scoped),
                                 cloud_known=sum(record['cloud'] is not None for record,_ in scoped),
                                 **{strategy:_metrics(results) for strategy,results in outcomes.items()}))
    return dict(source=source,**{'from':start},through=through,split_at=split if records else None,
                covered=sum(record['cloud'] is not None for record in records),candidates=len(records),
                bonus_points=BONUS_POINTS,rows=rows)


def report(db,prices,end,now):
    since=now-WEEK
    records=[json.loads(row[0]) for row in db.execute("SELECT v FROM meta922 WHERE k>=? AND k<?",
             (f'{KEY}{max(0,since-5*MINUTE):013d}:',f'{KEY}{now+1:013d}:'))]
    return summarize(records,prices,end,since=since,through=now)


def replay_records(tf, trials, points, offset):
    """Research-only reconstruction with an explicit verification grace."""
    step=tf*MINUTE
    stamps=[point[0] for point in points]
    for trial in trials:
        # A full earlier TF must already have settled, even when archived flow has no ingest timestamp.
        available=bisect_right(stamps,trial['s']-step)-1
        point=points[available] if available>=0 else None
        yield observation(tf,trial,trial['s']+step+offset,point)


def archive_snapshot(path, *, days=7):
    """Sequential replay for research; archived flow may include later recoveries."""
    from pathlib import Path
    import sqlite3
    from rf_alerts import LIVE_BARS, MODEL_CONFIG, RECOVERY_GRACE_MS, run_model

    uri=Path(path).resolve().as_uri()+'?mode=ro'
    with closing(sqlite3.connect(uri,uri=True)) as db:
        db.row_factory=sqlite3.Row
        last=db.execute('SELECT max(s) FROM candles WHERE tf=1').fetchone()[0]
        if last is None:
            return summarize([],{},0,since=0,through=0,source='archive_replay')
        end=last+MINUTE
        since=end-days*24*60*MINUTE
        frames={tf:[dict(row) for row in db.execute(
            'SELECT s,o,h,l,c,v FROM candles WHERE tf=? AND s>=? AND s+?<=? ORDER BY s',
            (tf,since-LIVE_BARS*tf*MINUTE,tf*MINUTE,end))]
                for tf in FRAMES}
        prices={row['s']:row for row in frames[1] if row['s']>=since}
        trials=run_model('--cloud-trials',dict(config=MODEL_CONFIG,frames=frames,cloud_bonus=BONUS_POINTS),60)
        external=flow_cloud.external_history(db)
        records=[]
        for tf in FRAMES:
            points=cloud_points(db,tf,frames[tf],since-MAX_CLOUD_AGE_BARS*tf*MINUTE,external=external)
            records.extend(replay_records(tf,trials[str(tf)],points,RECOVERY_GRACE_MS))
        return summarize(records,prices,end,since=since,through=end,source='archive_replay')


if __name__=='__main__':
    import argparse

    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('snapshot',help='Read-only SQLite archive; one market per database.')
    parser.add_argument('--days',type=int,default=7,choices=range(1,8))
    args=parser.parse_args()
    print(json.dumps(archive_snapshot(args.snapshot,days=args.days),ensure_ascii=False))
