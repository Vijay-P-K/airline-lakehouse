"""Reference (slowly-changing) sources + landing-area writer for the batch feeds."""
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

AIRPORTS = [
    ('BLR', 'VOBL', 'Kempegowda International', 'Bengaluru', 'IN', 13.1979, 77.7063, 'Asia/Kolkata', 3000),
    ('DEL', 'VIDP', 'Indira Gandhi International', 'Delhi', 'IN', 28.5562, 77.1000, 'Asia/Kolkata', 777),
    ('BOM', 'VABB', 'Chhatrapati Shivaji Maharaj Intl', 'Mumbai', 'IN', 19.0896, 72.8656, 'Asia/Kolkata', 39),
    ('HYD', 'VOHS', 'Rajiv Gandhi International', 'Hyderabad', 'IN', 17.2403, 78.4294, 'Asia/Kolkata', 2024),
    ('DXB', 'OMDB', 'Dubai International', 'Dubai', 'AE', 25.2532, 55.3657, 'Asia/Dubai', 62),
    ('SIN', 'WSSS', 'Changi', 'Singapore', 'SG', 1.3644, 103.9915, 'Asia/Singapore', 22),
]
CODES = [a[0] for a in AIRPORTS]
TIERS = ['BLUE', 'SILVER', 'GOLD', 'PLATINUM']
FIRST = ['Aarav', 'Diya', 'Ishaan', 'Meera', 'Rohan', 'Ananya', 'Kabir', 'Sara']
LAST = ['Sharma', 'Iyer', 'Reddy', 'Khan', 'Patel', 'Nair', 'Gupta', 'Das']

BASELINE_DAY = date(2026, 12, 5)      # CRM snapshots AFTER this day carry tier upgrades (SCD2 demo)
FLEET_TYPES = [('A320neo', 'Airbus', 150, 24, 6), ('737-800', 'Boeing', 162, 20, 8),
               ('A321neo', 'Airbus', 180, 28, 10), ('787-8', 'Boeing', 214, 30, 18)]
FX = [('INR', 1.0), ('USD', 83.10), ('AED', 22.65), ('SGD', 62.30)]


def customers(n, as_of, upgrade=False):
    """Deterministic CRM snapshot; `upgrade` bumps every 10th member's loyalty tier."""
    rows = []
    for i in range(1, n + 1):
        r = random.Random(i)
        tier = r.choices(range(4), weights=[70, 20, 8, 2])[0]
        bumped = upgrade and i % 10 == 0 and tier < 3
        if bumped:
            tier += 1
        first, last = r.choice(FIRST), r.choice(LAST)
        rows.append({'customer_id': f'C{i:07d}', 'first_name': first, 'last_name': last,
                     'email': f'{first}.{last}{i}@example.com'.lower(),
                     'phone': f'+91{r.randint(7000000000, 9999999999)}',
                     'date_of_birth': (date(1960, 1, 1) + timedelta(days=r.randint(0, 17000))).isoformat(),
                     'country_code': 'IN', 'loyalty_tier': TIERS[tier], 'loyalty_points': r.randint(0, 90000),
                     'signup_date': (date(2018, 1, 1) + timedelta(days=r.randint(0, 2000))).isoformat(),
                     'updated_at': f'{as_of}T06:00:00Z' if bumped else '2026-01-01T06:00:00Z',
                     'is_deleted': 'false'})
    return rows


def fleet(n=26):
    """Fleet covering every tail build_schedule can assign (VT-S{A..Z}A)."""
    rows = []
    for i in range(n):
        t = FLEET_TYPES[i % len(FLEET_TYPES)]
        rows.append({'tail_number': f'VT-S{chr(65 + i % 26)}A', 'aircraft_type': t[0], 'manufacturer': t[1],
                     'seats_economy': t[2], 'seats_premium': t[3], 'seats_business': t[4],
                     'delivery_date': (date(2018, 1, 1) + timedelta(days=200 * i)).isoformat(),
                     'status': 'ACTIVE'})
    return rows


def fx_rates(as_of):
    return [{'rate_date': as_of.isoformat(), 'currency': c, 'inr_per_unit': r} for c, r in FX]


def _write_csv(path, header, rows):
    with path.open('w', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def write_reference_landing(out, as_of, n=300):
    """Write one CRM-style snapshot of all four reference sources to landing/<name>/ingest_date=<as_of>/."""
    out = Path(out)
    upgrade = as_of > BASELINE_DAY

    def sink(name, fname, write):
        d = out / name / f'ingest_date={as_of}'
        d.mkdir(parents=True, exist_ok=True)
        write(d / fname)

    sink('customers', 'customers.json',
         lambda p: p.write_text('\n'.join(json.dumps(r) for r in customers(n, as_of, upgrade)) + '\n'))
    sink('airports', 'airports.csv',
         lambda p: _write_csv(p, ['airport_code', 'icao_code', 'name', 'city', 'country_code', 'latitude',
                                  'longitude', 'timezone', 'elevation_ft'], AIRPORTS))
    sink('aircraft_fleet', 'fleet.json',
         lambda p: p.write_text('\n'.join(json.dumps(r) for r in fleet()) + '\n'))
    sink('fx_rates', 'fx.json',
         lambda p: p.write_text('\n'.join(json.dumps(r) for r in fx_rates(as_of)) + '\n'))
