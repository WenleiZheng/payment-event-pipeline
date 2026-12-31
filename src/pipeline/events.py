"""Synthetic payment events with the faults a real feed has, plus the answer the pipeline should reach.

Pure Python: the expected totals are computed here, independently of the Spark code checked against them.
"""

import json
import random
from collections import Counter
from datetime import UTC, datetime, timedelta

CURRENCIES = ("EUR", "GBP", "USD")
START = datetime(2026, 3, 1, tzinfo=UTC)
DAYS = 7


def generate(n: int, seed: int = 42, duplicates: float = 0.03, late: float = 0.02,
             malformed: float = 0.005) -> tuple[list[tuple[str, str]], dict]:
    """Return (key, value) messages in sending order and the expected result."""
    rng = random.Random(seed)
    messages, valid = [], []
    step = DAYS * 86400 / n
    for i in range(n):
        occurred = START + timedelta(seconds=int(i * step))
        if rng.random() < late:  # sent now, happened up to two days earlier
            occurred = max(START, occurred - timedelta(hours=rng.randint(6, 48)))
        event = {
            "event_id": f"e{seed}-{i}",
            "account_id": f"a{rng.randrange(5000)}",
            "merchant_id": f"m{rng.randrange(200)}",
            "amount_cents": rng.randint(50, 50_000),
            "currency": rng.choice(CURRENCIES),
            "occurred_at": occurred.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        if rng.random() < malformed:
            messages.append((event["account_id"], break_event(event, rng)))
            continue
        valid.append(event)
        messages.append((event["account_id"], json.dumps(event)))
    # A producer retry sends the same event again a little later.
    repeats = rng.sample(valid, int(n * duplicates))
    for event in repeats:
        messages.insert(rng.randrange(len(messages)), (event["account_id"], json.dumps(event)))
    totals = Counter()
    for e in valid:
        totals[f"{e['occurred_at'][:10]}|{e['currency']}"] += e["amount_cents"]
    return messages, {
        "messages": len(messages), "unique_valid_events": len(valid), "duplicates": len(repeats),
        "malformed": n - len(valid), "cents_by_day_currency": dict(sorted(totals.items())),
    }


def break_event(event: dict, rng: random.Random) -> str:
    kind = rng.choice(("truncated", "missing_amount", "negative_amount", "bad_time", "bad_currency"))
    if kind == "truncated":
        return json.dumps(event)[:25]
    broken = dict(event)
    if kind == "missing_amount":
        del broken["amount_cents"]
    elif kind == "negative_amount":
        broken["amount_cents"] = -broken["amount_cents"]
    elif kind == "bad_time":
        broken["occurred_at"] = "yesterday"
    else:
        broken["currency"] = "???"
    return json.dumps(broken)
