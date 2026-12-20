#!/usr/bin/env python3
"""Create a new private manager input from owner-supplied availability."""
import argparse, json, os
from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[1]
def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))
def intervals(values):
    out=[]
    for pair in values:
        if not isinstance(pair,list) or len(pair)!=2:
            raise ValueError("time window must contain two dates")
        a,b=(datetime.fromisoformat(v) for v in pair)
        if a.utcoffset() is None or b.utcoffset() is None or a>=b or any(t.second or t.microsecond for t in (a,b)):
            raise ValueError("invalid time window")
        out.append((a,b))
    out.sort()
    if any(x[1]>y[0] for x,y in zip(out,out[1:])):
        raise ValueError("overlapping windows")
    return out
def build(availability, tasks):
    if set(availability)!={"windows","reserve","resources"}:
        raise ValueError("expected windows, reserve, resources")
    windows=intervals(availability["windows"])
    if not windows:
        raise ValueError("provide actual availability")
    for a,b in intervals(availability["reserve"]):
        if not any(x<=a and b<=y for x,y in windows):
            raise ValueError("reserve outside availability")
    for values in availability["resources"].values():
        intervals(values)
    known=set()
    for t in tasks:
        if t["id"] in known or not set(t.get("after",[]))<=known or not t["criteria"]:
            raise ValueError("invalid task ID, criteria or dependency")
        m=t["minutes"]
        if len(m)!=3 or sorted(m)!=m or min(m)<=0:
            raise ValueError("invalid estimates")
        known.add(t["id"])
    # final review is eligible no earlier than the fifth scheduled development date;
    # owner must still confirm the actual five-day pilot has happened.
    dates=sorted({a.date() for a,_ in windows})
    if len(dates)<5:
        raise ValueError("provide five planned development days")
    fifth=min(a for a,_ in windows if a.date()==dates[4])
    tasks=[dict(t) for t in tasks]
    tasks[-1]["release"]=fifth.isoformat(timespec="minutes")
    return {**availability,"tasks":tasks}
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--availability",required=True)
    ap.add_argument("--out",required=True)
    args=ap.parse_args()
    output=build(load(args.availability),load(ROOT/"management/phase0-tasks.json"))
    p=Path(args.out).expanduser()
    if not p.is_absolute():
        ap.error("output must be an absolute path")
    if p.resolve().is_relative_to(ROOT):
        ap.error("output must be outside project repository")
    if p.parent.stat().st_mode & 0o077:
        ap.error("output directory must be private (0700)")
    fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w",encoding="utf-8") as f:
        json.dump(output,f,ensure_ascii=False,indent=2)
        f.write("\n")
    print("Created private input:",p)
if __name__=="__main__":
    main()
