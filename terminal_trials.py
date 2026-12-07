"""Prospective evaluation of final-direction policies."""

from collections import Counter
import json

from operations import MINUTE, signal_id


FRAMES = (1, 3, 5)
DAY = 1440 * MINUTE


def challenger_side(decision):
    # Use only experts admitted to the existing live decision process.
    model_votes = {decision['models'].get(name) for name in ('price','structure','flow')} & {-1,1}
    if len(model_votes) != 1:
        return 0
    side = next(iter(model_votes))
    market = decision['market']
    supporting = (market.get('spot'),market.get('interest'),market.get('liquidation'))
    if (market.get('futures') != side or side not in supporting or -side in supporting
            or decision['models'].get('combined') == -side or market.get('premium') == side):
        return 0
    return side


def latest_frame(db, tf):
    row = db.execute('SELECT v FROM meta922 WHERE k=?',(f'terminal_trial_{tf}',)).fetchone()
    return json.loads(row[0]) if row else []


def save(db,tf,stamp,t,stage,reason,reference,challenger):
    key = f'terminal_trial_{tf}'
    with db:
        history = latest_frame(db,tf)
        if history and history[-1]['s'] >= stamp:
            return
        rows = [row for row in history if row['at'] >= t-DAY]
        rows.append(dict(s=stamp,at=t,stage=stage,reason=reason,
                         reference=reference,challenger=challenger))
        db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',(key,json.dumps(rows,ensure_ascii=False)))


def snapshot(db,t):
    records, gates = [], []
    for tf in FRAMES:
        recent = [row for row in latest_frame(db,tf) if row['at'] >= t-DAY]
        counts = Counter(row['stage'] for row in recent)
        gates.append(dict(tf=tf,n=len(recent),counts=dict(counts)))
        for row in recent:
            for policy in ('reference','challenger'):
                side = row[policy]
                if side:
                    name = f'direction_{policy}_{tf}'
                    records.append(dict(s=row['s'],at=row['at'],side=side,tf=tf,groups=[name],
                                        id=signal_id(name,row['s'],tf,side)))
    return records,gates
