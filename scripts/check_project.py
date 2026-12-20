#!/usr/bin/env python3
from pathlib import Path
from build_pilot_input import build, load
import copy
ROOT=Path(__file__).resolve().parents[1]
for name in ("README.md","AGENTS.md","ROADMAP.md","docs/PHASE-0.md","management/START.md","management/PROMPTS.md"):
    assert (ROOT/name).stat().st_size>0, name
a=load(ROOT/"management/availability.example.json")
t=load(ROOT/"management/phase0-tasks.json")
r=build(a,t)
assert len(r["tasks"])==4
assert r["tasks"][-1]["release"].startswith("2027-01-08")
bad=copy.deepcopy(a); bad["reserve"]=[["2027-01-04T18:00+09:00","2027-01-04T18:30+09:00"]]
try: build(bad,t)
except ValueError: pass
else: raise AssertionError("out-of-window reserve accepted")
bad=copy.deepcopy(t); bad[0]["after"]=["unknown"]
try: build(a,bad)
except ValueError: pass
else: raise AssertionError("unknown dependency accepted")
print("PASS: package files, initial task IDs/dependencies, example input, gate release and negative cases.")
