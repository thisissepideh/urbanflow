"""Street reference data (dim_streets). Used by the simulator and exported to data/dim_streets.csv."""
import csv, os, random
from collections import namedtuple

CITY = "Tehran"
Street = namedtuple("Street", "street_id street_name region_id region_name free_flow_speed road_capacity popularity")

# (name, type)  E = expressway, A = arterial, L = local street
_RAW = [
    ("Valiasr Street", "A"), ("Azadi Street", "A"), ("Enghelab Street", "A"), ("Shariati Street", "A"), ("Resalat Expressway", "E"),
    ("Hemmat Expressway", "E"), ("Modarres Expressway", "E"), ("Chamran Expressway", "E"), ("Kordestan Highway", "E"), ("Karimkhan Street", "A"),
    ("Vanak Street", "L"), ("Pasdaran Street", "A"), ("Jordan Street", "L"), ("Gandhi Street", "L"), ("Mirdamad Street", "A"),
    ("Sattarkhan Street", "A"), ("Tehranpars Street", "A"), ("Piroozi Street", "A"), ("Shahrak-e-Gharb Blvd", "L"), ("Kashani Blvd", "E"),
    ("Naser Khosrow Street", "L"), ("Jomhouri Street", "A"), ("Ferdowsi Street", "L"), ("Hafez Street", "L"), ("Sadeghieh Blvd", "L"),
    ("Navab Expressway", "E"), ("Shahid Rajaee Street", "A"), ("Ayatollah Saeedi Expressway", "E"), ("Beheshti Street", "A"), ("Mofatteh Street", "L"),
]
_REGIONS = [1, 3, 6, 8, 12, 15]
_PROFILE = {"E": (85, 220, 1.00), "A": (60, 160, 0.90), "L": (45, 100, 0.70)}


def build_streets(seed=42):
    rng = random.Random(seed)
    out = []
    for i, (name, kind) in enumerate(_RAW):
        ff, cap, pop = _PROFILE[kind]
        rid = _REGIONS[i // 5]
        out.append(Street(101 + i, name, rid, f"District {rid}", float(ff + rng.choice([-5, 0, 5])),
                          int(cap * rng.uniform(0.9, 1.1)), round(pop * rng.uniform(0.85, 1.1), 2)))
    return out


STREETS = build_streets()


def write_csv(path):
    with open(path, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["street_id", "street_name", "region_id", "free_flow_speed", "road_capacity"])
        for s in STREETS:
            w.writerow([s.street_id, s.street_name, s.region_id, s.free_flow_speed, s.road_capacity])


if __name__ == "__main__":
    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "dim_streets.csv")
    write_csv(out)
    print("wrote", os.path.abspath(out), len(STREETS), "streets")
