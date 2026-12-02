"""Deterministic synthetic telemetry; no external data or dependencies."""
from pathlib import Path
import random, json, datetime
ROOT=Path(__file__).parent

def generate():
    rng=random.Random(42); start=datetime.datetime(2026,1,1,tzinfo=datetime.timezone.utc)
    out=ROOT/'data'; out.mkdir(exist_ok=True)
    for batch in range(6):
        rows=[]
        for minute in range(batch*50,(batch+1)*50):
            for d in range(24):
                fault=(d in (3,11,19) and minute%100 in range(70,85))
                rows.append(dict(event_id=f'{minute:03}-{d:02}',device_id=f'M{d+1:02}',event_time=(start+datetime.timedelta(minutes=minute)).isoformat(),temperature=round(rng.gauss(97 if fault else 65,3),2),vibration=round(max(0,rng.gauss(8 if fault else 2,0.5)),2),pressure=round(rng.gauss(105,5),2),batch_id=batch))
        # Deliberately repeated records, plus distinct invalid readings.
        rows+= [dict(r) for r in rows[:30]]
        for i in range(20):
            rows.append(dict(rows[i],event_id=f'bad-{batch}-{i}',temperature=999))
        (out/f'batch_{batch+1:02}.json').write_text(''.join(json.dumps(r)+'\n' for r in rows))
if __name__=='__main__': generate()
