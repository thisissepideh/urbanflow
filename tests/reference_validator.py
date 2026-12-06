#!/usr/bin/env python3
"""
Reference implementation (plain Python) of the validation rules in docs/schema.md.
Use it to check a JSONL file offline, without Kafka/Spark, and to know what the pipeline SHOULD do.

  python tests/reference_validator.py data/traffic_events.jsonl          # per-line verdicts + summary
  python tests/reference_validator.py data/traffic_events.jsonl --sql    # + ClickHouse query to compare
"""
import argparse, collections, csv, json, os, re, sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CSV = os.path.join(HERE, "..", "data", "Tehran_Streets_By_District.csv")
WEATHERS = {"Sunny", "Cloudy", "Rainy", "Snowy"}


def load_reference(path=CSV):
    reg, sname, pair = {}, {}, set()
    with open(path, encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            reg[int(r["district_id"])] = r["district_name"]
            sname[int(r["street_id"])] = r["street_name"]
            pair.add((int(r["street_id"]), int(r["district_id"])))
    return reg, sname, pair


def num(v):
    if isinstance(v, bool):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def reasons(e, ref):
    reg, sname, pair = ref
    out, g = [], (e.get if isinstance(e, dict) else (lambda k: None))
    eid = g("event_id")
    if eid is None or not str(eid).strip():
        out.append("null_event_id")
    elif not re.fullmatch(r"evt_[0-9a-f]{16}", str(eid)):
        out.append("bad_event_id_format")
    try:
        datetime.strptime(str(g("event_time")), "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        out.append("bad_event_time")
    if not g("city") or not str(g("city")).strip():
        out.append("missing_city")
    rid, sid = num(g("region_id")), num(g("street_id"))
    rid = int(rid) if rid is not None else None
    sid = int(sid) if sid is not None else None
    if rid is None or rid not in reg:
        out.append("bad_region_id")
    elif g("region_name") is None or str(g("region_name")).strip() != reg[rid]:
        out.append("bad_region_name")
    if sid is None or sid not in sname:
        out.append("bad_street_id")
    elif g("street_name") is None or str(g("street_name")).strip() != sname[sid]:
        out.append("bad_street_name")
    if rid in reg and sid in sname and (sid, rid) not in pair:
        out.append("street_not_in_region")
    vc, sp, de, oc, te, pr = (num(g(k)) for k in ("vehicle_count", "average_speed", "traffic_density", "occupancy", "temperature", "precipitation"))
    if vc is None or not 0 <= vc <= 2000: out.append("bad_vehicle_count")
    if sp is None or not 0 <= sp <= 200: out.append("bad_average_speed")
    if de is None or not 0 <= de <= 1: out.append("bad_traffic_density")
    if oc is None or not 0 <= oc <= 1: out.append("bad_occupancy")
    w = g("weather")
    if w not in WEATHERS: out.append("bad_weather")
    if te is None or not -50 <= te <= 60: out.append("bad_temperature")
    if pr is None or not 0 <= pr <= 200: out.append("bad_precipitation")
    if w in WEATHERS and te is not None and pr is not None:
        if (w == "Sunny" and pr > 0) or (w == "Cloudy" and pr >= 1) or \
           (w == "Rainy" and (pr <= 0 or te <= 0)) or (w == "Snowy" and (pr <= 0 or te > 2)):
            out.append("weather_inconsistent")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--sql", action="store_true", help="print a ClickHouse query that counts the expected valid rows")
    a = ap.parse_args()
    ref = load_reference()
    lines = [l for l in open(a.file, encoding="utf-8-sig") if l.strip()]
    rejected, valid_keys, valid_ids = [], set(), []
    for i, l in enumerate(lines, 1):
        try:
            e = json.loads(l)
        except ValueError:
            e = None
        r = reasons(e, ref) if e is not None else ["unparseable_json"]
        if r:
            rejected.append((i, r))
        else:
            valid_keys.add((e["event_id"], e["event_time"]))
            valid_ids.append(e["event_id"])
    print(f"lines: {len(lines)}")
    print(f"rejected records: {len(rejected)}")
    for i, r in rejected:
        print(f"  line {i:>4}: {', '.join(r)}")
    dup_valid = len(valid_ids) - len(valid_keys)
    print(f"valid lines: {len(valid_ids)}  | duplicate copies among them: {dup_valid}")
    print(f"EXPECTED rows in traffic_events after dedup: {len(valid_keys)}")
    if a.sql:
        ids = ",".join(f"'{k}'" for k in sorted({k for k, _ in valid_keys}))
        print("\n-- ClickHouse (run after the replay; event_time is shifted, so compare by event_id):")
        print(f"SELECT count() FROM urbanflow.traffic_events FINAL WHERE event_id IN ({ids});")


if __name__ == "__main__":
    main()
