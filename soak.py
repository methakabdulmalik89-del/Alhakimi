"""Manual, read-only continuity measurement; never sends signals."""
import argparse
import glob
import json
import os
import subprocess
import sys
import time
from pathlib import Path


def session(seconds, period, output):
    start = time.time()
    deadline = time.monotonic()+seconds
    runs = []
    out = Path(output)
    def checkpoint():
        out.write_text(json.dumps({'start':start,'end':time.time(),'runs':runs},indent=2))
    checkpoint()
    while deadline-time.monotonic() > 60:
        tick = time.monotonic()
        wall = time.time()
        Path('report.json').unlink(missing_ok=True)
        try:
            p = subprocess.run([sys.executable,'scanner.py'],env={**os.environ,'MODE':'audit'},timeout=min(1800,deadline-time.monotonic()))
            code = p.returncode
        except subprocess.TimeoutExpired:
            code = 124
        report = json.loads(Path('report.json').read_text()) if Path('report.json').exists() else None
        runs.append({'start':wall,'end':time.time(),'code':code,'report':report})
        checkpoint()
        time.sleep(max(0,min(period-(time.monotonic()-tick),deadline-time.monotonic())))
    # Record actual observed end; no artificial extension to a requested duration.
    checkpoint()
    return int(not runs or any(r['code'] for r in runs))


def aggregate(pattern):
    sessions = [json.loads(Path(p).read_text()) for p in glob.glob(pattern,recursive=True)]
    runs = sorted([r for x in sessions for r in x['runs']],key=lambda r:r['start'])
    duration = runs[-1]['end']-runs[0]['start'] if runs else 0
    max_gap = max([max(0,b['start']-a['end']) for a,b in zip(runs,runs[1:])] or [0])
    success = [r for r in runs if r['code']==0 and r['report'] and r['report']['stats']['valid']==r['report']['contracts']]
    summary = {'sessions':len(sessions),'scan_span_hours':duration/3600,'runs':len(runs),'successful_full_coverage_runs':len(success),'max_gap_seconds':max_gap,'pass':len(sessions)==5 and duration>=86400 and len(success)==len(runs) and bool(runs) and max_gap<=900}
    Path('continuity_report.json').write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary,indent=2))
    return int(not summary['pass'])

if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('--seconds',type=int,default=18000); p.add_argument('--period',type=int,default=300); p.add_argument('--output',default='session.json'); p.add_argument('--aggregate'); a=p.parse_args()
    raise SystemExit(aggregate(a.aggregate) if a.aggregate else session(a.seconds,a.period,a.output))
