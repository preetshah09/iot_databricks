"""Local reference pipeline; SQLite simulates checkpoint/replay behaviour, not Spark."""
import sqlite3,json
from pathlib import Path
from generate import generate
ROOT=Path(__file__).parent

def run():
    generate(); db=sqlite3.connect(ROOT/'telemetry.sqlite')
    db.executescript('''CREATE TABLE IF NOT EXISTS batches(name TEXT PRIMARY KEY); CREATE TABLE IF NOT EXISTS events(event_id TEXT PRIMARY KEY, device_id TEXT, event_time TEXT, temperature REAL, vibration REAL, pressure REAL, severity TEXT); CREATE TABLE IF NOT EXISTS rejected(event_id TEXT PRIMARY KEY, reason TEXT); CREATE TABLE IF NOT EXISTS audit(name TEXT PRIMARY KEY, raw INTEGER, valid INTEGER, duplicates INTEGER, rejected INTEGER);''')
    for p in sorted((ROOT/'data').glob('*.json')):
        if db.execute('SELECT 1 FROM batches WHERE name=?',(p.name,)).fetchone(): continue
        raw=valid=dup=bad=0
        with db:
            for line in p.read_text().splitlines():
                r=json.loads(line);raw+=1
                if not(-40<=r['temperature']<=150 and 0<=r['vibration']<=30 and 0<=r['pressure']<=200 and r['event_id'] and r['device_id'] and r['event_time']):
                    db.execute('INSERT OR IGNORE INTO rejected VALUES (?,?)',(r['event_id'],'OUT_OF_RANGE'));bad+=1;continue
                sev='Critical' if r['temperature']>=90 and r['vibration']>=7 else 'Warning' if r['temperature']>=85 or r['vibration']>=5 else 'Normal'
                cur=db.execute('INSERT OR IGNORE INTO events VALUES (?,?,?,?,?,?,?)',(r['event_id'],r['device_id'],r['event_time'],r['temperature'],r['vibration'],r['pressure'],sev))
                if cur.rowcount:valid+=1
                else:dup+=1
            db.execute('INSERT INTO audit VALUES (?,?,?,?,?)',(p.name,raw,valid,dup,bad));db.execute('INSERT INTO batches VALUES (?)',(p.name,))
    db.row_factory=sqlite3.Row
    totals=dict(db.execute('SELECT SUM(raw) raw,SUM(valid) valid,SUM(duplicates) duplicates,SUM(rejected) rejected FROM audit').fetchone())
    assert totals==dict(raw=7500,valid=7200,duplicates=180,rejected=120),totals
    events=[dict(r) for r in db.execute('SELECT * FROM events ORDER BY event_time,device_id')]
    assert len(events)==7200 and db.execute('SELECT COUNT(*) FROM rejected').fetchone()[0]==120
    assert any(r['severity']=='Critical' for r in events)
    data=dict(events=events,totals=totals,audit=[dict(r) for r in db.execute('SELECT * FROM audit ORDER BY name')])
    (ROOT/'results.json').write_text(json.dumps(data,separators=(',',':')))
    template=(ROOT/'dashboard_template.html').read_text();(ROOT/'index.html').write_text(template.replace('/*DATA*/null',json.dumps(data,separators=(',',':'))))
    print(totals, 'Critical:',sum(r['severity']=='Critical' for r in events), 'Warning:',sum(r['severity']=='Warning' for r in events));db.close()
if __name__=='__main__':run()
