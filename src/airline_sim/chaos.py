"""Kafka-shaped chaos: duplicates, truncated JSON, business-invalid rows, out-of-order delivery."""
import json
import random
from dataclasses import dataclass


@dataclass(frozen=True)
class ChaosConfig:
    duplicate: float = 0.02
    malformed: float = 0.01
    invalid: float = 0.02


def _key_for(e):
    if 'flight' in e:
        f = e['flight']
        return f"{f['flight_number']}|{f['flight_date']}"      # produce.py keying
    return e['booking']['pnr']


def to_messages(events, rng, config=None):
    """Turn clean events into (key, value) Kafka messages, then misbehave like a real feed.

    malformed lines are keyless (the producer died mid-send); invalid flights get an origin
    that fails the IATA regex; duplicates replay a message; everything is shuffled out of order.
    """
    cfg = config or ChaosConfig()
    out = []
    for e in events:
        r = rng.random()
        line = json.dumps(e)
        if r < cfg.malformed:                                  # truncated mid-JSON: unparseable downstream
            out.append((None, line[: len(line) // 2]))
            continue
        if r < cfg.malformed + cfg.invalid and 'flight' in e:  # business-invalid: origin fails IATA regex
            bad = json.loads(line)
            bad['flight']['origin'] = 'BL'
            line = json.dumps(bad)
        out.append((_key_for(e), line))
        if rng.random() < cfg.duplicate:
            out.append((_key_for(e), line))
    rng.shuffle(out)
    return out
