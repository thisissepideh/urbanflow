#!/usr/bin/env python3
"""
UrbanFlow traffic simulator (schema v2: real Tehran streets, ~5% faulty records).

- Each "sensor" is one (street_id, district_id) row of Tehran_Streets_By_District.csv.
  A stratified sample of sensors (same number per district) reports one event every --interval seconds.
- Traffic follows daily rush hours and the weather; weather/temperature/precipitation are always consistent.
- ~5% of records are faulty (any invalid field), ~3% are duplicated, ~2% arrive late.

Examples:
  python simulator.py --dry-run --count 20                          # print only, no Kafka
  python simulator.py --bootstrap localhost:29092                   # 220 sensors x 1 event / 10 s = 22 events/s
  python simulator.py --sensors 440 --interval 10 --speedup 60      # 1 real minute = 1 simulated hour
"""
import argparse, csv, heapq, json, math, os, random, signal, sys, time, uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CSV = os.path.join(HERE, "..", "data", "Tehran_Streets_By_District.csv")
CITY = "Tehran"
LOCAL_OFFSET = timedelta(hours=3, minutes=30)  # Tehran, only used for the daily rush-hour pattern
MANDATORY = ["event_id", "event_time", "city", "region_id", "region_name", "street_id", "street_name",
             "vehicle_count", "average_speed", "traffic_density", "occupancy", "weather",
             "temperature", "precipitation"]


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


# ---- reference data ---------------------------------------------------------------------------
def load_streets(path):
    rows = []
    with open(path, encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            rows.append({"street_id": int(r["street_id"]), "district_id": int(r["district_id"]),
                         "district_name": r["district_name"], "street_name": r["street_name"],
                         "ffs": float(r["free_flow_speed"]), "cap": int(float(r["road_capacity"]))})
    return rows


def pick_sensors(rows, total, seed=42):
    """Stratified sample: the same number of sensors in every district (deterministic)."""
    rng = random.Random(seed)
    by_d = {}
    for r in rows:
        by_d.setdefault(r["district_id"], []).append(r)
    per = max(1, math.ceil(total / len(by_d)))
    out = []
    for d in sorted(by_d):
        out += rng.sample(by_d[d], min(per, len(by_d[d])))
    for s in out:  # popularity: bigger roads are busier, plus a fixed per-street factor
        s["pop"] = (0.75 + 0.35 * random.Random(s["street_id"] * 31 + s["district_id"]).random()) * (0.85 + 0.3 * min(s["cap"], 1500) / 1500)
    return out


# ---- traffic + weather model ------------------------------------------------------------------
def hour_load(h):
    """Base traffic load 0..1 for a local hour. Peaks ~08:00 and ~17:30, small lunch bump."""
    g = lambda x, mu, s: math.exp(-((x - mu) ** 2) / (2 * s * s))
    return min(1.0, 0.12 + 0.65 * g(h, 8, 1.2) + 0.70 * g(h, 17.5, 1.6) + 0.30 * g(h, 13, 2.0))


class Weather:
    """Slowly changing weather (Markov chain). Rules: Sunny precip=0; Cloudy precip<1;
    Rainy precip>0 and temp>0; Snowy precip>0 and temp<=2."""
    TRANS = {
        "Sunny": [("Sunny", .60), ("Cloudy", .35), ("Rainy", .03), ("Snowy", .02)],
        "Cloudy": [("Sunny", .30), ("Cloudy", .40), ("Rainy", .22), ("Snowy", .08)],
        "Rainy": [("Sunny", .10), ("Cloudy", .45), ("Rainy", .40), ("Snowy", .05)],
        "Snowy": [("Sunny", .05), ("Cloudy", .45), ("Rainy", .10), ("Snowy", .40)],
    }

    def __init__(self, rng, t):
        self.rng, self.state, self.intensity = rng, "Sunny", 0.0
        self.next_change = t

    @staticmethod
    def base_temp(t):
        local = t + LOCAL_OFFSET
        doy = local.timetuple().tm_yday
        h = local.hour + local.minute / 60
        return 17 - 14 * math.cos(2 * math.pi * (doy - 15) / 365) + 5 * math.sin(2 * math.pi * (h - 9) / 24)

    def _fit(self, t):
        bt = self.base_temp(t)
        if self.state == "Snowy" and bt > 3:
            self.state = "Rainy"
        if self.state == "Rainy" and bt <= 0:
            self.state = "Snowy"

    def update(self, t):
        if t >= self.next_change:
            opts = self.TRANS[self.state]
            self.state = self.rng.choices([o[0] for o in opts], [o[1] for o in opts])[0]
            self.intensity = {"Rainy": self.rng.uniform(0.5, 10), "Snowy": self.rng.uniform(0.3, 5)}.get(self.state, 0.0)
            self.next_change = t + timedelta(minutes=self.rng.randint(30, 180))
        self._fit(t)

    def sample(self, t):
        temp = self.base_temp(t) + self.rng.gauss(0, 0.6)
        if self.state in ("Rainy", "Cloudy"):
            temp -= 2
        precip = 0.0
        if self.state == "Snowy":
            temp = min(temp, 2.0 - abs(self.rng.gauss(0, 0.4)))
            precip = max(0.1, self.intensity * self.rng.uniform(0.7, 1.3))
        elif self.state == "Rainy":
            temp = max(temp, 0.5 + abs(self.rng.gauss(0, 0.3)))
            precip = max(0.1, self.intensity * self.rng.uniform(0.7, 1.3))
        return self.state, round(temp, 1), round(precip, 1)


WEATHER_SPEED = {"Sunny": 1.0, "Cloudy": 0.98, "Rainy": 0.85, "Snowy": 0.65}
WEATHER_LOAD = {"Sunny": 0.0, "Cloudy": 0.0, "Rainy": 0.10, "Snowy": 0.18}


def make_event(rng, t, s, weather):
    local = t + LOCAL_OFFSET
    w, temp, precip = weather.sample(t)
    load = hour_load(local.hour + local.minute / 60) * s["pop"] + WEATHER_LOAD[w]
    density = clamp(load + rng.gauss(0, 0.06), 0.02, 1.0)
    ffs = s["ffs"]
    speed = ffs * (1 - 0.8 * density ** 1.6) * WEATHER_SPEED[w] + rng.gauss(0, 0.04 * ffs)
    speed = clamp(speed, min(3.0, ffs * 0.3), ffs * 1.05)
    return {
        "event_id": f"evt_{uuid.uuid4().hex[:16]}",
        "event_time": t.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "city": CITY,
        "region_id": s["district_id"],
        "region_name": s["district_name"],
        "street_id": s["street_id"],
        "street_name": s["street_name"],
        "vehicle_count": int(clamp(s["cap"] * density * rng.uniform(0.85, 1.1), 0, 2000)),
        "average_speed": round(speed, 1),
        "traffic_density": round(density, 2),
        "occupancy": round(clamp(density * 0.92 + rng.gauss(0, 0.04), 0, 1), 2),
        "weather": w,
        "temperature": temp,
        "precipitation": precip,
    }


# ---- fault injection (each one makes the record invalid) ---------------------------------------
class Ctx:
    rows = []
    districts = {}
    street_districts = {}


def _set(k, v):
    def f(e, rng):
        e[k] = v
    return f

def _missing(e, rng):
    del e[rng.choice(MANDATORY)]

def _other_region_name(e, rng):
    e["region_name"] = rng.choice([n for i, n in Ctx.districts.items() if i != e["region_id"]])

def _other_street_name(e, rng):
    while True:
        n = rng.choice(Ctx.rows)["street_name"]
        if n != e["street_name"]:
            e["street_name"] = n
            return

def _street_not_in_region(e, rng):
    owners = Ctx.street_districts.get(e["street_id"], set())          # a street can belong to several districts
    others = [i for i in Ctx.districts if i not in owners]
    if not others:                                                      # street exists in every district
        e["street_id"] = 999999
        return
    d = rng.choice(others)
    e["region_id"], e["region_name"] = d, Ctx.districts[d]   # names stay consistent, but street is not in that district

def _neg_count(e, rng):
    e["vehicle_count"] = -rng.randint(1, 50)

def _speed(e, rng):
    e["average_speed"] = rng.choice([999, -5, 350.5])

def _snow_hot(e, rng):
    e["weather"], e["temperature"], e["precipitation"] = "Snowy", rng.uniform(15, 35), rng.uniform(0.5, 5)

def _sunny_rain(e, rng):
    e["weather"], e["precipitation"] = "Sunny", round(rng.uniform(5, 40), 1)

def _rain_dry(e, rng):
    e["weather"], e["precipitation"], e["temperature"] = "Rainy", 0.0, round(rng.uniform(5, 20), 1)

def _snow_mild(e, rng):
    e["weather"], e["temperature"], e["precipitation"] = "Snowy", round(rng.uniform(8, 25), 1), round(rng.uniform(0.5, 5), 1)

def _cloudy_heavy(e, rng):
    e["weather"], e["precipitation"] = "Cloudy", round(rng.uniform(5, 30), 1)

def _bad_event_id_format(e, rng):
    e["event_id"] = rng.choice([f"evt_{uuid.uuid4().hex[:10]}", f"EVT-{rng.randint(1000, 99999)}",
                                f"evt_{'z' * 16}", uuid.uuid4().hex[:16]])

FAULTS = {
    "null_event_id": _set("event_id", None),
    "bad_event_id_format": _bad_event_id_format,
    "missing_field": _missing,
    "bad_event_time": _set("event_time", "2026-13-45 25:61:99"),
    "empty_city": _set("city", ""),
    "region_name_mismatch": _other_region_name,
    "unknown_region_id": _set("region_id", 99),
    "null_region_name": _set("region_name", None),
    "street_name_mismatch": _other_street_name,
    "unknown_street_id": _set("street_id", 999999),
    "null_street_id": _set("street_id", None),
    "street_not_in_region": _street_not_in_region,
    "negative_vehicle_count": _neg_count,
    "vehicle_count_too_large": _set("vehicle_count", 5000),
    "speed_out_of_range": _speed,
    "non_numeric_speed": _set("average_speed", "fast"),
    "density_out_of_range": _set("traffic_density", 1.8),
    "occupancy_out_of_range": _set("occupancy", -0.3),
    "invalid_weather": _set("weather", "Foggy"),
    "absurd_temperature": _set("temperature", 900),
    "negative_precipitation": _set("precipitation", -4.0),
    "snow_in_hot_weather": _snow_hot,
    "sunny_with_rain": _sunny_rain,
    "rainy_without_precip": _rain_dry,
    "snow_mild_temperature": _snow_mild,
    "cloudy_heavy_rain": _cloudy_heavy,
}
FAULT_NAMES = list(FAULTS)


# ---- sinks -------------------------------------------------------------------------------------
class DryRunSink:
    def send(self, key, value):
        print(value)

    def close(self):
        pass


class KafkaSink:
    def __init__(self, bootstrap, topic, stats):
        from confluent_kafka import Producer
        self.topic, self.stats = topic, stats
        self.p = Producer({
            "bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True,
            "retries": 10, "retry.backoff.ms": 500, "delivery.timeout.ms": 30000,
            "linger.ms": 20, "compression.type": "lz4",
        })
        self._wait_for_broker()

    def _wait_for_broker(self):
        delay = 1
        while True:
            try:
                self.p.list_topics(timeout=5)
                print("[sim] connected to Kafka", flush=True)
                return
            except Exception as e:
                print(f"[sim] Kafka not reachable ({e}); retry in {delay}s", flush=True)
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def _on_delivery(self, err, msg):
        if err:
            self.stats["delivery_errors"] += 1
            print(f"[sim] delivery failed: {err}", file=sys.stderr, flush=True)
        else:
            self.stats["acked"] += 1

    def send(self, key, value):
        for _ in range(5):
            try:
                self.p.produce(self.topic, key=key, value=value, on_delivery=self._on_delivery)
                break
            except BufferError:
                self.p.poll(0.5)
            except Exception as e:
                self.stats["send_errors"] += 1
                print(f"[sim] produce error: {e}", file=sys.stderr, flush=True)
                time.sleep(1)
        self.p.poll(0)

    def close(self):
        self.p.flush(30)


# ---- replay a JSONL fixture ---------------------------------------------------------------------
def replay(a):
    """Send the lines of a JSONL file to Kafka as they are (faulty and duplicate lines included).
    By default event_time is shifted so that the newest event in the file is 'now' (keeps relative order,
    duplicates stay identical) - otherwise old events fall behind Spark's watermark."""
    stats = Counter()
    sink = DryRunSink() if a.dry_run else KafkaSink(a.bootstrap, a.topic, stats)
    lines = [l.rstrip("\n") for l in open(a.replay, encoding="utf-8-sig") if l.strip()]
    recs, times = [], []
    for l in lines:
        try:
            o = json.loads(l)
        except Exception:
            o = None
        recs.append(o)
        if isinstance(o, dict) and isinstance(o.get("event_time"), str):
            try:
                times.append(datetime.strptime(o["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc))
            except ValueError:
                pass
    shift = timedelta(0)
    if times and not a.replay_keep_times:
        shift = datetime.now(timezone.utc) - max(times)
    print(f"[sim] replaying {len(lines)} lines from {a.replay} (time shift {shift})", file=sys.stderr, flush=True)
    for l, o in zip(lines, recs):
        payload = l
        if isinstance(o, dict) and shift:
            try:
                t = datetime.strptime(o["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                o["event_time"] = (t + shift).strftime("%Y-%m-%dT%H:%M:%SZ")
                payload = json.dumps(o, separators=(",", ":"), ensure_ascii=False)
            except Exception:
                pass                                  # invalid / missing event_time is sent untouched
        key = str(o["street_id"]) if isinstance(o, dict) and o.get("street_id") is not None else None
        sink.send(key, payload)
        stats["sent"] += 1
        if a.replay_rate > 0:
            time.sleep(1.0 / a.replay_rate)
    sink.close()
    print("[sim] replay finished:", dict(stats), file=sys.stderr, flush=True)


# ---- main --------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="UrbanFlow traffic simulator")
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="traffic-events")
    ap.add_argument("--streets", default=DEFAULT_CSV, help="path to Tehran_Streets_By_District.csv")
    ap.add_argument("--sensors", type=int, default=220, help="number of (street, district) sensors (same count per district)")
    ap.add_argument("--interval", type=float, default=10, help="seconds between two events of the same sensor")
    ap.add_argument("--speedup", type=float, default=1, help="simulated time speed factor (60 = 1 real min is 1 sim hour)")
    ap.add_argument("--start", help="simulated start time, ISO UTC (default: now)")
    ap.add_argument("--bad-rate", type=float, default=0.05, help="probability that a record is faulty")
    ap.add_argument("--dup-rate", type=float, default=0.03, help="fraction of duplicated records")
    ap.add_argument("--late-rate", type=float, default=0.02, help="fraction of late events (30-90 s old)")
    ap.add_argument("--count", type=int, default=0, help="stop after N events (0 = forever)")
    ap.add_argument("--until-now", action="store_true", help="stop when simulated time reaches the real current time (for --start in the past)")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--replay", help="send the lines of this JSONL file instead of generating events (e.g. data/traffic_events.jsonl)")
    ap.add_argument("--replay-rate", type=float, default=20, help="lines per second in replay mode")
    ap.add_argument("--replay-keep-times", action="store_true", help="do not shift event_time to 'now' in replay mode")
    ap.add_argument("--dry-run", action="store_true", help="print to stdout instead of Kafka")
    a = ap.parse_args()

    if a.replay:
        return replay(a)
    rng = random.Random(a.seed)
    rows = load_streets(a.streets)
    Ctx.rows = rows
    Ctx.districts = {r["district_id"]: r["district_name"] for r in rows}
    for r in rows:
        Ctx.street_districts.setdefault(r["street_id"], set()).add(r["district_id"])
    sensors = pick_sensors(rows, a.sensors)

    stats = Counter()
    sink = DryRunSink() if a.dry_run else KafkaSink(a.bootstrap, a.topic, stats)
    sim_start = datetime.fromisoformat(a.start.replace("Z", "+00:00")) if a.start else datetime.now(timezone.utc)
    weather = Weather(rng, sim_start)
    pending = []     # [countdown, key, payload] duplicates waiting to be re-sent
    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    def emit(key, payload, kind):
        sink.send(key, payload)
        stats["sent"] += 1
        stats[kind] += 1
        for item in pending[:]:
            item[0] -= 1
            if item[0] <= 0:
                pending.remove(item)
                sink.send(item[1], item[2])
                stats["sent"] += 1
                stats["duplicate"] += 1

    def produce_one(t, s):
        weather.update(t)
        if rng.random() < a.late_rate:
            t = t - timedelta(seconds=rng.randint(30, 90))
            stats["late"] += 1
        ev = make_event(rng, t, s, weather)
        key = str(s["street_id"])
        kind = "valid"
        if rng.random() < a.bad_rate:
            if rng.random() < 0.05:                        # not even JSON
                emit(None, '{"event_id": "evt_broken", "vehicle_c', "malformed_json")
                return
            name = rng.choice(FAULT_NAMES)
            FAULTS[name](ev, rng)
            kind = "bad_" + name
            if ev.get("street_id") is None:
                key = None
        payload = json.dumps(ev, separators=(",", ":"), ensure_ascii=False)
        emit(key, payload, kind)
        if rng.random() < a.dup_rate:
            pending.append([rng.randint(1, 20), key, payload])

    wall0 = time.time()      # wall clock, so event_time stays correct even after the laptop sleeps
    now = time.time()
    heap = [(now + rng.uniform(0, a.interval), i) for i in range(len(sensors))]
    heapq.heapify(heap)
    last_report = time.monotonic()
    print(f"[sim] sensors={len(sensors)} interval={a.interval}s -> ~{len(sensors) / a.interval:.1f} events/s | "
          f"bad={a.bad_rate} dup={a.dup_rate} late={a.late_rate} speedup={a.speedup}x dry_run={a.dry_run}",
          file=sys.stderr, flush=True)
    while running:
        now = time.time()
        while heap and heap[0][0] <= now and running:
            due, i = heapq.heappop(heap)
            sim_now = sim_start + timedelta(seconds=(now - wall0) * a.speedup)
            if a.until_now and sim_now >= datetime.now(timezone.utc):
                print("[sim] simulated time reached now -> history is complete", file=sys.stderr, flush=True)
                running = False
                break
            produce_one(sim_now, sensors[i])
            nxt = due + a.interval
            heapq.heappush(heap, (nxt if nxt > now else now + a.interval, i))   # no catch-up burst after sleep
            if a.count and stats["sent"] >= a.count:
                running = False
        if time.monotonic() - last_report >= 10:
            last_report = time.monotonic()
            bad = sum(v for k, v in stats.items() if k.startswith("bad_") or k == "malformed_json")
            print(f"[sim] sent={stats['sent']} valid={stats['valid']} bad={bad} dup={stats['duplicate']} "
                  f"late={stats['late']} acked={stats['acked']} errors={stats['delivery_errors'] + stats['send_errors']}",
                  file=sys.stderr, flush=True)
        time.sleep(0.02)
    sink.close()
    print("[sim] stopped:", dict(stats), file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
