"""One-call dataset generation: a day of flights plus the bookings they carry."""
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .flights import build_schedule, iso, simulate_flight, uid


@dataclass
class Dataset:
    day: str
    n_flights: int
    flight_events: list = field(default_factory=list)
    booking_events: list = field(default_factory=list)


def _bookings(f, pax, cancelled, rng, n_customers):
    events = []
    for _ in range(5):
        pnr = ''.join(rng.choices('ABCDEFGHJKLMNPQRSTUVWXYZ23456789', k=6))
        n_pax = rng.choice([1, 1, 2, 3])
        segs = [{'segment_id': f'{pnr}-1-{p + 1}', 'passenger_seq': p + 1, 'flight_number': f.flight_number,
                 'flight_date': f.flight_date, 'origin': f.origin, 'destination': f.destination,
                 'fare_class': rng.choice(['Y', 'B', 'M', 'W', 'J']),
                 'base_fare': round(rng.uniform(2500, 18000), 2), 'taxes': 450.0,
                 'ancillary': rng.choice([0.0, 0.0, 500.0, 900.0])} for p in range(n_pax)]
        total = round(sum(s['base_fare'] + s['taxes'] + s['ancillary'] for s in segs), 2)
        booked = (datetime.fromisoformat(f.scheduled_departure_ts.replace('Z', '+00:00'))
                  - timedelta(days=rng.randint(2, 40)))
        b = {'pnr': pnr, 'customer_id': None if rng.random() < 0.15 else f'C{rng.randint(1, n_customers):07d}',
             'channel': rng.choice(['WEB', 'MOBILE', 'AGENT']), 'currency': 'INR', 'booking_ts': iso(booked),
             'status': 'CONFIRMED', 'total_amount': total, 'pax_count': n_pax, 'segments': segs}
        events.append({'event_id': uid(rng), 'event_type': 'BOOKING_CREATED', 'event_ts': iso(booked),
                       'schema_version': '1.0', 'booking': dict(b)})
        if rng.random() < 0.10 or cancelled:
            events.append({'event_id': uid(rng), 'event_type': 'BOOKING_CANCELLED',
                           'event_ts': iso(booked + timedelta(days=1)), 'schema_version': '1.0',
                           'booking': {**b, 'status': 'CANCELLED'}})
    return events


def generate(day, days=1, n_customers=200, seed=1, scale=0.4):
    """Simulate `days` of operations; scale is the fraction of the 40-flight daily schedule to fly
    (floored at 20 flights so the downstream DQ assertions always have enough rows to bite on)."""
    rng = random.Random(seed)
    n = max(20, round(40 * scale * days))
    ds = Dataset(day.isoformat(), n)
    for f in build_schedule(day, n, seed=seed):
        events, outcome = simulate_flight(f, rng)
        ds.flight_events.extend(events)
        ds.booking_events.extend(_bookings(f, outcome.pax, outcome.status == 'CANCELLED', rng, n_customers))
    return ds
