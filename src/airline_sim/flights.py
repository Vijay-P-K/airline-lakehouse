"""Deterministic flight schedule + per-flight event replay (make_data semantics, importable)."""
import dataclasses
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .reference import CODES


def iso(dt):
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def uid(rng):
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


@dataclass(frozen=True)
class Flight:
    flight_number: str
    flight_date: str
    origin: str
    destination: str
    tail_number: str
    scheduled_departure_ts: str
    scheduled_arrival_ts: str

    @property
    def flight_key(self):
        return f'{self.flight_number}_{self.flight_date}_{self.origin}_{self.destination}'


@dataclass(frozen=True)
class FlightOutcome:
    status: str          # terminal state: ARRIVED or CANCELLED
    pax: int             # passengers boarded (0 when cancelled)


def build_schedule(day, n, seed=None):
    """Plan n flights for `day`; deterministic for a given (day, seed)."""
    rng = random.Random(seed if seed is not None else day.toordinal())
    out = []
    for i in range(n):
        o, d = rng.sample(CODES, 2)
        dep = datetime(day.year, day.month, day.day, rng.choice([2, 5, 8, 11, 15]),
                       rng.choice([0, 15, 30, 45]), tzinfo=timezone.utc)
        arr = dep + timedelta(minutes=rng.randint(70, 300))
        out.append(Flight(f'SW{100 + i}', day.isoformat(), o, d, f'VT-S{chr(65 + i % 26)}A', iso(dep), iso(arr)))
    return out


def simulate_flight(f, rng):
    """Replay one flight: SCHEDULED -> (CANCELLED | DEPARTED -> ARRIVED)."""
    def ev(kind, ts, **payload):
        body = {'gate': None, 'terminal': None, 'actual_ts': None, 'delay_minutes': None, 'delay_code': None,
                'pax_count': None, 'diverted_to': None, 'cancel_reason': None}
        body.update(payload)
        return {'event_id': uid(rng), 'event_type': kind, 'event_ts': iso(ts), 'schema_version': '1.0',
                'flight': dataclasses.asdict(f), 'payload': body}

    dep = datetime.fromisoformat(f.scheduled_departure_ts.replace('Z', '+00:00'))
    arr = datetime.fromisoformat(f.scheduled_arrival_ts.replace('Z', '+00:00'))
    events = [ev('SCHEDULED', dep - timedelta(hours=48))]
    if rng.random() < 0.03:
        events.append(ev('CANCELLED', dep - timedelta(hours=2), cancel_reason='WX'))
        return events, FlightOutcome('CANCELLED', 0)
    delay = rng.choice([0, 0, 0, 5, 10, 20, 45, 90])
    pax = rng.randint(90, 180)
    events.append(ev('DEPARTED', dep + timedelta(minutes=delay), actual_ts=iso(dep + timedelta(minutes=delay)),
                     delay_minutes=delay, pax_count=pax))
    adelay = delay + rng.randint(-10, 10)
    events.append(ev('ARRIVED', arr + timedelta(minutes=adelay), actual_ts=iso(arr + timedelta(minutes=adelay)),
                     delay_minutes=adelay))
    return events, FlightOutcome('ARRIVED', pax)
