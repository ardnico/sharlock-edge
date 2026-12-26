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
assert r["tasks"] == t
by_id = {task["id"]: task for task in r["tasks"]}
assert by_id["EDGE-P0-04"]["after"] == ["EDGE-P0-03"]
assert "release" not in by_id["EDGE-P0-04"]
assert not any("5開発日" in criterion for criterion in by_id["EDGE-P0-04"]["criteria"])
first_window = a["windows"][0]
single_day = dict(a, windows=[first_window], reserve=[])
assert build(single_day, t)["tasks"] == t
explicit = copy.deepcopy(t)
explicit[-1]["release"] = first_window[0]
assert build(single_day, explicit)["tasks"] == explicit
for invalid in (dict(single_day, windows=[]), dict(single_day, windows=[first_window, first_window])):
    try: build(invalid, t)
    except ValueError: pass
    else: raise AssertionError("missing or overlapping availability accepted")
bad_estimate = copy.deepcopy(t)
bad_estimate[0]["minutes"] = [60, 30, 90]
try: build(a, bad_estimate)
except ValueError: pass
else: raise AssertionError("invalid estimate accepted")
bad=copy.deepcopy(a); bad["reserve"]=[["2027-01-04T18:00+09:00","2027-01-04T18:30+09:00"]]
try: build(bad,t)
except ValueError: pass
else: raise AssertionError("out-of-window reserve accepted")
bad=copy.deepcopy(t); bad[0]["after"]=["unknown"]
try: build(a,bad)
except ValueError: pass
else: raise AssertionError("unknown dependency accepted")
print("PASS: package files, initial task IDs/dependencies, availability, explicit release, technical gate and negative cases.")
