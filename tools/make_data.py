"""make_data.py - tiny SkyWays data generator (stdlib only).

python make_data.py --out landing --day 2026-12-05            # first run
python make_data.py --out landing --day 2026-12-06 --seed 2   # later run => NEW files (incremental demo)
python make_data.py --out landing --day 2026-12-07 --upgrade   # CRM snapshot where some tiers changed (SCD2 demo)
"""
import argparse
import csv
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

AIRPORTS = [
    ("BLR", "VOBL", "Kempegowda International", "Bengaluru", "IN", 13.1979, 77.7063, "Asia/Kolkata", 3000),
    ("DEL", "VIDP", "Indira Gandhi International", "Delhi", "IN", 28.5562, 77.1000, "Asia/Kolkata", 777),
    ("BOM", "VABB", "Chhatrapati Shivaji Maharaj Intl", "Mumbai", "IN", 19.0896, 72.8656, "Asia/Kolkata", 39),
    ("HYD", "VOHS", "Rajiv Gandhi International", "Hyderabad", "IN", 17.2403, 78.4294, "Asia/Kolkata", 2024),
    ("DXB", "OMDB", "Dubai International", "Dubai", "AE", 25.2532, 55.3657, "Asia/Dubai", 62),
    ("SIN", "WSSS", "Changi", "Singapore", "SG", 1.3644, 103.9915, "Asia/Singapore", 22),
]
CODES = [a[0] for a in AIRPORTS]
TIERS = ["BLUE", "SILVER", "GOLD", "PLATINUM"]
FIRST = ["Aarav", "Diya", "Ishaan", "Meera", "Rohan", "Ananya", "Kabir", "Sara"]
LAST = ["Sharma", "Iyer", "Reddy", "Khan", "Patel", "Nair", "Gupta", "Das"]


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def uid(rng):
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def flight_events(day, rng, n=40):
    events, flights = [], []
    for i in range(n):
        o, d = rng.sample(CODES, 2)
        dep = datetime(day.year, day.month, day.day, rng.choice([2, 5, 8, 11, 15]), rng.choice([0, 15, 30, 45]), tzinfo=timezone.utc)
        arr = dep + timedelta(minutes=rng.randint(70, 300))
        f = {"flight_number": f"SW{100 + i}", "flight_date": day.isoformat(), "origin": o, "destination": d,
             "tail_number": f"VT-S{chr(65 + i % 26)}A", "scheduled_departure_ts": iso(dep), "scheduled_arrival_ts": iso(arr)}

        def ev(kind, ts, **payload):
            body = {"gate": None, "terminal": None, "actual_ts": None, "delay_minutes": None, "delay_code": None,
                    "pax_count": None, "diverted_to": None, "cancel_reason": None}
            body.update(payload)
            return {"event_id": uid(rng), "event_type": kind, "event_ts": iso(ts), "schema_version": "1.0", "flight": f, "payload": body}

        events.append(ev("SCHEDULED", dep - timedelta(hours=48)))
        if rng.random() < 0.03:
            events.append(ev("CANCELLED", dep - timedelta(hours=2), cancel_reason="WX"))
            flights.append((f, 0, True))
            continue
        delay = rng.choice([0, 0, 0, 5, 10, 20, 45, 90])
        pax = rng.randint(90, 180)
        events.append(ev("DEPARTED", dep + timedelta(minutes=delay), actual_ts=iso(dep + timedelta(minutes=delay)), delay_minutes=delay, pax_count=pax))
        adelay = delay + rng.randint(-10, 10)
        events.append(ev("ARRIVED", arr + timedelta(minutes=adelay), actual_ts=iso(arr + timedelta(minutes=adelay)), delay_minutes=adelay))
        flights.append((f, pax, False))
    return events, flights


def booking_events(flights, rng, n_customers=200):
    events = []
    for f, pax, cancelled in flights:
        for _ in range(5):
            pnr = "".join(rng.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", k=6))
            n_pax = rng.choice([1, 1, 2, 3])
            segs = [{"segment_id": f"{pnr}-1-{p + 1}", "passenger_seq": p + 1, "flight_number": f["flight_number"],
                     "flight_date": f["flight_date"], "origin": f["origin"], "destination": f["destination"],
                     "fare_class": rng.choice(["Y", "B", "M", "W", "J"]), "base_fare": round(rng.uniform(2500, 18000), 2),
                     "taxes": 450.0, "ancillary": rng.choice([0.0, 0.0, 500.0, 900.0])} for p in range(n_pax)]
            total = round(sum(s["base_fare"] + s["taxes"] + s["ancillary"] for s in segs), 2)
            booked = datetime.fromisoformat(f["scheduled_departure_ts"].replace("Z", "+00:00")) - timedelta(days=rng.randint(2, 40))
            b = {"pnr": pnr, "customer_id": None if rng.random() < 0.15 else f"C{rng.randint(1, n_customers):07d}",
                 "channel": rng.choice(["WEB", "MOBILE", "AGENT"]), "currency": "INR", "booking_ts": iso(booked),
                 "status": "CONFIRMED", "total_amount": total, "pax_count": n_pax, "segments": segs}
            events.append({"event_id": uid(rng), "event_type": "BOOKING_CREATED", "event_ts": iso(booked), "schema_version": "1.0", "booking": dict(b)})
            if rng.random() < 0.10 or cancelled:
                b2 = {**b, "status": "CANCELLED"}
                events.append({"event_id": uid(rng), "event_type": "BOOKING_CANCELLED", "event_ts": iso(booked + timedelta(days=1)),
                               "schema_version": "1.0", "booking": b2})
    return events


def dirty(events, rng):
    """duplicates (2%), truncated JSON (1%), business-invalid origin (1%), then shuffle => out-of-order"""
    out = []
    for e in events:
        r = rng.random()
        line = json.dumps(e)
        if r < 0.01:
            out.append(line[: len(line) // 2])
            continue
        if r < 0.02 and "flight" in e:
            bad = json.loads(line)
            bad["flight"]["origin"] = "BL"
            line = json.dumps(bad)
        out.append(line)
        if rng.random() < 0.02:
            out.append(line)
    rng.shuffle(out)
    return out


def customers(n, upgrade):
    rows = []
    for i in range(1, n + 1):
        r = random.Random(i)
        tier = r.choices(range(4), weights=[70, 20, 8, 2])[0]
        if upgrade and i % 10 == 0 and tier < 3:
            tier += 1
        f, last = r.choice(FIRST), r.choice(LAST)
        rows.append({"customer_id": f"C{i:07d}", "first_name": f, "last_name": last, "email": f"{f}.{last}{i}@example.com".lower(),
                     "phone": f"+91{r.randint(7000000000, 9999999999)}", "date_of_birth": (date(1960, 1, 1) + timedelta(days=r.randint(0, 17000))).isoformat(),
                     "country_code": "IN", "loyalty_tier": TIERS[tier], "loyalty_points": r.randint(0, 90000),
                     "signup_date": (date(2018, 1, 1) + timedelta(days=r.randint(0, 2000))).isoformat(),
                     "updated_at": "2026-12-07T06:00:00Z" if upgrade and i % 10 == 0 else "2026-01-01T06:00:00Z", "is_deleted": "false"})
    return rows


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="landing")
    p.add_argument("--day", default=date.today().isoformat())
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--upgrade", action="store_true", help="CRM snapshot with some loyalty-tier upgrades")
    a = p.parse_args()
    day, rng, out = date.fromisoformat(a.day), random.Random(a.seed), Path(a.out)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

    fe, flights = flight_events(day, rng)
    be = booking_events(flights, rng)
    for domain, evs in (("flight", fe), ("booking", be)):
        d = out / f"{domain}_events" / f"ingest_date={day}"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"events-{stamp}-s{a.seed}.jsonl").write_text("\n".join(dirty(evs, rng)) + "\n")

    d = out / "customers" / f"ingest_date={day}"
    d.mkdir(parents=True, exist_ok=True)
    (d / "customers.json").write_text("\n".join(json.dumps(r) for r in customers(200, a.upgrade)) + "\n")

    d = out / "airports" / f"ingest_date={day}"
    d.mkdir(parents=True, exist_ok=True)
    with (d / "airports.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["airport_code", "icao_code", "name", "city", "country_code", "latitude", "longitude", "timezone", "elevation_ft"])
        w.writerows(AIRPORTS)
    print(f"flight events: {len(fe)}, booking events: {len(be)} -> {out}/")


if __name__ == "__main__":
    main()
