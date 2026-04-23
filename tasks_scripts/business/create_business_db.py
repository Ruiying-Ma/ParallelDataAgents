#!/usr/bin/env python3
"""
Create business.sqlite with geolocation, company, employee, and salary tables.

Scale targets
  - 5,000  companies
  - 150,000 employees
  - ~3.75 million salary rows  (avg ~25 years per employee)

All geographic data and phone numbers follow Brazilian conventions,
matching the source geolocation table from E_commerce.sqlite.
"""

import math
import os
import random
import sqlite3
from collections import Counter, defaultdict

# ── Configuration ─────────────────────────────────────────────────────────────
SCRIPT_DIR      = os.path.dirname(os.path.abspath(__file__))
SRC_DB          = os.path.join(SCRIPT_DIR, "E_commerce.sqlite")
DST_DB          = os.path.join(SCRIPT_DIR, "business.sqlite")

N_COMPANIES     = 5_000
N_EMPLOYEES     = 150_000
DRIVE_RADIUS_KM = 100.0   # 1-hour drive at ~100 km/h (straight-line estimate)
WFH_ARBIT_FRAC  = 0.35    # fraction of WFH employees allowed at arbitrary address
BATCH_COMMIT    = 50      # companies per SQLite commit
SEED            = 42

random.seed(SEED)

# ── Reference data ────────────────────────────────────────────────────────────
FIRST_NAMES_M = [
    "joao", "pedro", "carlos", "paulo", "lucas", "gabriel", "rafael", "mateus",
    "vitor", "felipe", "andre", "bruno", "daniel", "eduardo", "fernando",
    "gustavo", "henrique", "igor", "julio", "leonardo", "marcelo", "nicolas",
    "otavio", "rodrigo", "sergio", "thiago", "wagner", "alex", "bernardo", "caio",
]
FIRST_NAMES_F = [
    "maria", "ana", "julia", "beatriz", "laura", "camila", "amanda", "leticia",
    "patricia", "isabela", "fernanda", "gabriela", "larissa", "natalia", "priscila",
    "renata", "sabrina", "tatiana", "vanessa", "alice", "barbara", "claudia",
    "debora", "elisa", "flavia", "helena", "iris", "jessica", "karen", "livia",
]
LAST_NAMES = [
    "silva", "santos", "oliveira", "souza", "rodrigues", "ferreira", "alves",
    "pereira", "lima", "gomes", "costa", "martins", "araujo", "melo", "barbosa",
    "cardoso", "nascimento", "ribeiro", "carvalho", "moreira", "nunes", "freitas",
    "batista", "monteiro", "mendes", "pinto", "xavier", "rocha", "correia", "dias",
]
EMAIL_DOMAINS = [
    "gmail.com", "yahoo.com.br", "hotmail.com", "outlook.com",
    "uol.com.br", "terra.com.br", "ig.com.br", "bol.com.br",
]
# Brazilian state → valid DDD (area code) list
STATE_DDD = {
    "AC": ["68"], "AL": ["82"], "AP": ["96"], "AM": ["92", "97"],
    "BA": ["71", "73", "74", "75", "77"], "CE": ["85", "88"],
    "DF": ["61"], "ES": ["27", "28"], "GO": ["62", "64"],
    "MA": ["98", "99"], "MT": ["65", "66"], "MS": ["67"],
    "MG": ["31", "32", "33", "34", "35", "37", "38"],
    "PA": ["91", "93", "94"], "PB": ["83"],
    "PR": ["41", "42", "43", "44", "45", "46"],
    "PE": ["81", "87"], "PI": ["86", "89"],
    "RJ": ["21", "22", "24"], "RN": ["84"],
    "RS": ["51", "53", "54", "55"], "RO": ["69"], "RR": ["95"],
    "SC": ["47", "48", "49"],
    "SP": ["11", "12", "13", "14", "15", "16", "17", "18", "19"],
    "SE": ["79"], "TO": ["63"],
}

# ── Pure-function helpers ──────────────────────────────────────────────────────

def haversine(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in km between two lat/lng points."""
    R = 6_371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return 2 * R * math.asin(math.sqrt(min(1.0, a)))


def gen_phone(state: str) -> str:
    """Brazilian mobile phone: +55 (DDD) 9XXXX-XXXX, guaranteed unique."""
    ddd = random.choice(STATE_DDD.get(state, ["11"]))
    while True:
        digits = "9" + "".join(str(random.randint(0, 9)) for _ in range(8))
        candidate = f"+55 ({ddd}) {digits[:5]}-{digits[5:]}"
        if candidate not in _used_phones:
            _used_phones.add(candidate)
            return candidate


_used_emails: set = set()
_used_phones: set = set()

def gen_email(gender: str) -> str:
    """
    Generate a unique email address.
    Tries first.last@domain; if already taken appends an incrementing integer
    (first.last1@domain, first.last2@domain, …) until a fresh address is found.
    """
    first  = random.choice(FIRST_NAMES_M if gender == "M" else FIRST_NAMES_F)
    last   = random.choice(LAST_NAMES)
    domain = random.choice(EMAIL_DOMAINS)
    base   = f"{first}.{last}"
    candidate = f"{base}@{domain}"
    n = 1
    while candidate in _used_emails:
        candidate = f"{base}{n}@{domain}"
        n += 1
    _used_emails.add(candidate)
    return candidate


def pareto_salary() -> int:
    """
    Zipf-like base salary in [8_000, 280_000] (BRL).
    Uses inverse-CDF of Pareto(x_min=8000, alpha=2.5): lower values far more common.
    """
    x_min, alpha = 8_000, 2.5
    u = random.random()
    return min(int(x_min / (u ** (1.0 / alpha))), 280_000)


def correlated_raise_interval(rate: float) -> int:
    """
    Map salary_raise_rate ∈ [0.05, 0.15] → salary_raise_interval ∈ [5, 8].
    Monotone on expectation: higher rate → higher interval.
    Small jitter (±0.3) keeps values from being perfectly deterministic.
    """
    t        = (rate - 0.05) / 0.10          # normalise to [0, 1]
    interval = 5 + round(t * 3 + random.uniform(-0.3, 0.3))
    return max(5, min(8, interval))


# ── Geolocation ───────────────────────────────────────────────────────────────

# Brazil bounding box.  Extended eastward to -28.0° to include Fernando de
# Noronha (PE archipelago, lng ≈ -32.4°), which is a valid Brazilian zip.
_LAT_MIN, _LAT_MAX = -33.75,  5.27
_LNG_MIN, _LNG_MAX = -73.99, -28.0


def clean_geo(rows: list) -> list:
    """
    Remove three classes of anomalies from raw geolocation rows:

    1. Exact duplicate rows  (128 174 found in E_commerce.sqlite).
    2. Rows whose coordinates fall outside Brazil's bounding box
       (lat ∉ [-33.75, 5.27]  or  lng ∉ [-73.99, -28.0]).
       These are clearly mis-geocoded entries (some land in Europe or the US).
    3. For each zip prefix that carries more than one state label, the single
       minority-state row is a data-entry error (confirmed by coordinates).
       Keep only the majority state for each zip.

    City-name variants for the same zip (e.g. "sao paulo" / "são paulo") are
    NOT removed — they reflect accent encoding differences or legitimate
    multi-area zips and do not affect spatial correctness.
    """
    # ── Step 1: remove exact duplicates ──────────────────────────────────────
    seen: set = set()
    deduped  = []
    for row in rows:
        if row not in seen:
            seen.add(row)
            deduped.append(row)
    n_dup = len(rows) - len(deduped)

    # ── Step 2: remove out-of-bounds coordinates ──────────────────────────────
    in_bounds = [
        r for r in deduped
        if _LAT_MIN <= r[1] <= _LAT_MAX and _LNG_MIN <= r[2] <= _LNG_MAX
    ]
    n_oob = len(deduped) - len(in_bounds)

    # ── Step 3: remove minority-state rows per zip ────────────────────────────
    zip_state_counts: dict = defaultdict(Counter)
    for r in in_bounds:
        zip_state_counts[r[0]][r[4]] += 1

    dominant_state = {
        zp: counts.most_common(1)[0][0]
        for zp, counts in zip_state_counts.items()
    }
    multi_state_zips = sum(1 for c in zip_state_counts.values() if len(c) > 1)

    cleaned = [r for r in in_bounds if r[4] == dominant_state[r[0]]]
    n_state = len(in_bounds) - len(cleaned)

    print(f"  Geolocation cleaning:")
    print(f"    Exact duplicates removed :  {n_dup:>8,}")
    print(f"    Out-of-bounds rows removed: {n_oob:>8,}")
    print(f"    Wrong-state rows removed:   {n_state:>8,}  ({multi_state_zips} affected zips)")
    print(f"    Clean rows remaining:       {len(cleaned):>8,}")
    return cleaned


def load_geo(src_db: str):
    """
    Load and clean geolocation from E_commerce.sqlite.

    Returns
    -------
    geo_rows  : cleaned rows to copy into business.sqlite
    zip_list  : [(zip_prefix, avg_lat, avg_lng, city, state), …]
                one representative entry per unique zip prefix
    geo_grid  : {(lat_bucket, lng_bucket): [zip_list entries]}
                for fast spatial neighbourhood lookup
    """
    print("Loading geolocation …")
    con  = sqlite3.connect(src_db)
    raw  = con.execute(
        "SELECT geolocation_zip_code_prefix, geolocation_lat, geolocation_lng,"
        "       geolocation_city, geolocation_state FROM geolocation"
    ).fetchall()
    con.close()

    geo_rows = clean_geo(raw)

    # Aggregate: average lat/lng per zip prefix; city/state from majority state
    # (guaranteed unique per zip after step 3 of clean_geo)
    agg: dict = {}
    for zp, lat, lng, city, state in geo_rows:
        if zp not in agg:
            agg[zp] = {"lats": [], "lngs": [], "city": city, "state": state}
        agg[zp]["lats"].append(lat)
        agg[zp]["lngs"].append(lng)

    zip_list = []
    for zp, d in agg.items():
        avg_lat = sum(d["lats"]) / len(d["lats"])
        avg_lng = sum(d["lngs"]) / len(d["lngs"])
        zip_list.append((zp, avg_lat, avg_lng, d["city"], d["state"]))

    # Build 1-degree spatial grid for fast neighbourhood queries
    geo_grid: dict = defaultdict(list)
    for entry in zip_list:
        geo_grid[(int(entry[1]), int(entry[2]))].append(entry)

    print(f"  {len(zip_list):,} unique zip prefixes  |  {len(geo_grid):,} grid cells")
    return geo_rows, zip_list, geo_grid


def nearby_zips(clat: float, clng: float, geo_grid: dict) -> list:
    """
    Return all zip entries within DRIVE_RADIUS_KM of (clat, clng).
    Searches neighbouring 1-degree grid cells first, then filters by haversine.
    """
    delta = math.ceil(DRIVE_RADIUS_KM / 111.0) + 1   # degrees of latitude margin
    lat_b = int(clat)
    lng_b = int(clng)
    result = []
    for dlat in range(-delta, delta + 1):
        for dlng in range(-delta, delta + 1):
            for entry in geo_grid[(lat_b + dlat, lng_b + dlng)]:
                if haversine(clat, clng, entry[1], entry[2]) <= DRIVE_RADIUS_KM:
                    result.append(entry)
    return result


# ── Company size distribution ─────────────────────────────────────────────────

def make_company_sizes(n: int, total: int) -> list:
    """
    Power-law company sizes (Pareto α=1.2) scaled so they sum exactly to `total`.
    Most companies are small; a few are very large — realistic for real economies.
    """
    raw   = [random.paretovariate(1.2) for _ in range(n)]
    scale = total / sum(raw)
    sizes = [max(1, round(r * scale)) for r in raw]

    # Distribute rounding residual one-at-a-time across the largest companies
    diff  = total - sum(sizes)
    order = sorted(range(n), key=lambda i: -sizes[i])
    step  = 1 if diff > 0 else -1
    i     = 0
    while diff != 0:
        idx = order[i % n]
        if step == -1 and sizes[idx] <= 1:
            i += 1
            continue
        sizes[idx] += step
        diff        -= step
        i           += 1
    return sizes


# ── DDL ───────────────────────────────────────────────────────────────────────

SCHEMA = """
CREATE TABLE geolocation (
    geolocation_zip_code_prefix INTEGER,
    geolocation_lat             REAL,
    geolocation_lng             REAL,
    geolocation_city            TEXT,
    geolocation_state           TEXT
);

CREATE TABLE company (
    company_id              INTEGER PRIMARY KEY,
    company_city            TEXT    NOT NULL,
    company_state           TEXT    NOT NULL,
    company_zip_code_prefix INTEGER NOT NULL,
    wfh_policy              INTEGER NOT NULL,
    salary_raise_rate       REAL    NOT NULL,
    salary_raise_interval   INTEGER NOT NULL,
    base_salary             INTEGER NOT NULL,
    num_employees           INTEGER NOT NULL,
    avg_employee_age        REAL    NOT NULL
);

CREATE TABLE employee (
    eid                     INTEGER PRIMARY KEY,
    cid                     INTEGER NOT NULL REFERENCES company(company_id),
    age                     INTEGER NOT NULL,
    email                   TEXT    NOT NULL UNIQUE,
    phone                   TEXT    NOT NULL UNIQUE,
    gender                  TEXT    NOT NULL,
    address_city            TEXT    NOT NULL,
    address_state           TEXT    NOT NULL,
    address_zip_code_prefix INTEGER NOT NULL,
    avg_annual_salary       REAL    NOT NULL
);

CREATE TABLE salary (
    employee_id   INTEGER NOT NULL REFERENCES employee(eid),
    year          INTEGER NOT NULL,
    annual_salary REAL    NOT NULL,
    PRIMARY KEY (employee_id, year)
);

CREATE INDEX idx_employee_cid    ON employee(cid);
CREATE INDEX idx_salary_employee ON salary(employee_id);
"""


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    if os.path.exists(DST_DB):
        os.remove(DST_DB)

    geo_rows, zip_list, geo_grid = load_geo(SRC_DB)
    sizes = make_company_sizes(N_COMPANIES, N_EMPLOYEES)

    dst = sqlite3.connect(DST_DB)
    dst.execute("PRAGMA journal_mode = WAL")
    dst.execute("PRAGMA synchronous = NORMAL")
    dst.execute("PRAGMA cache_size = -65536")   # 64 MB page cache
    dst.executescript(SCHEMA)

    print("Copying geolocation …")
    dst.executemany("INSERT INTO geolocation VALUES (?,?,?,?,?)", geo_rows)
    dst.commit()

    print(f"Generating {N_COMPANIES:,} companies and {N_EMPLOYEES:,} employees …")
    eid = 1

    for cid in range(1, N_COMPANIES + 1):
        if cid % 500 == 0:
            pct = 100.0 * (eid - 1) / N_EMPLOYEES
            print(f"  [{cid:5,}/{N_COMPANIES}]  employees so far: {eid - 1:,}  ({pct:.1f} %)")

        # ── Company attributes ────────────────────────────────────────────────
        zp, clat, clng, ccity, cstate = random.choice(zip_list)
        wfh            = random.randint(0, 1)
        raise_rate     = round(random.uniform(0.05, 0.15), 4)
        raise_interval = correlated_raise_interval(raise_rate)
        base_salary    = pareto_salary()
        n_emp          = sizes[cid - 1]

        # Pre-compute zips reachable within 1-hour drive from this company
        near = nearby_zips(clat, clng, geo_grid)
        if not near:
            near = [(zp, clat, clng, ccity, cstate)]   # fallback to own location

        # ── Generate employees + salary rows ─────────────────────────────────
        emp_rows = []
        sal_rows = []
        ages     = []

        for _ in range(n_emp):
            age    = random.randint(22, 70)
            gender = random.choice(("F", "M"))

            # Address assignment (WFH rule)
            if wfh and random.random() < WFH_ARBIT_FRAC:
                azp, _, _, acity, astate = random.choice(zip_list)   # arbitrary
            else:
                azp, _, _, acity, astate = random.choice(near)       # within 100 km

            email = gen_email(gender)
            phone = gen_phone(astate)

            # Salary history for this employee
            # Working years: [2025-(age-22), 2025]  (inclusive on both ends)
            start_year = 2025 - (age - 22)
            first_sal  = base_salary * random.uniform(0.99, 1.01)
            year_sals  = []

            for yr in range(start_year, 2026):
                # Which raise period are we in?
                period  = (yr - start_year) // raise_interval
                nominal = first_sal * ((1 + raise_rate) ** period)
                actual  = round(nominal * random.uniform(0.99, 1.01), 2)
                year_sals.append(actual)
                sal_rows.append((eid, yr, actual))

            avg_sal = round(sum(year_sals) / len(year_sals), 2)

            emp_rows.append((
                eid, cid, age, email, phone, gender,
                acity, astate, azp, avg_sal,
            ))
            ages.append(age)
            eid += 1

        avg_age = round(sum(ages) / len(ages), 4)

        # ── Insert this company's data ────────────────────────────────────────
        dst.execute(
            "INSERT INTO company VALUES (?,?,?,?,?,?,?,?,?,?)",
            (cid, ccity, cstate, zp, wfh,
             raise_rate, raise_interval, base_salary, n_emp, avg_age),
        )
        dst.executemany("INSERT INTO employee VALUES (?,?,?,?,?,?,?,?,?,?)", emp_rows)
        dst.executemany("INSERT INTO salary VALUES (?,?,?)", sal_rows)

        if cid % BATCH_COMMIT == 0:
            dst.commit()

    dst.commit()

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\nFinal row counts:")
    for tbl in ("geolocation", "company", "employee", "salary"):
        (cnt,) = dst.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
        print(f"  {tbl:<15s}: {cnt:>12,}")

    dst.close()
    print(f"\nDone → {DST_DB}")


if __name__ == "__main__":
    main()
