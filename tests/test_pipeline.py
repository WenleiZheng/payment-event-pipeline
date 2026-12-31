import json

from pipeline.events import generate
from pipeline.reconcile import compare
from pipeline.spark import session
from pipeline.transform import classify, deduplicate


def test_generator_is_deterministic_and_counts_add_up():
    messages, expected = generate(2000, seed=7)
    assert (messages, expected) == generate(2000, seed=7)
    assert expected["messages"] == 2000 + expected["duplicates"]
    assert expected["unique_valid_events"] + expected["malformed"] == 2000
    assert expected["malformed"] > 0 and expected["duplicates"] == 60


def test_each_rejected_message_gets_a_reason_and_duplicates_collapse():
    good = {"event_id": "1", "merchant_id": "m1", "amount_cents": 5, "currency": "EUR",
            "occurred_at": "2026-03-01T10:00:00Z"}
    cases = [good, good, {**good, "event_id": "2", "amount_cents": -5}, {**good, "currency": "???"},
             {**good, "occurred_at": "yesterday"}, {"event_id": "3"}]
    values = [json.dumps(c) for c in cases] + ['{"event_id": "4', "not json"]
    rows = classify(session("test").createDataFrame([(v,) for v in values], "value STRING"))
    assert [r["reason"] for r in rows.collect()] == [
        None, None, "non_positive_amount", "unknown_currency", "bad_time", "missing_amount",
        "unreadable", "unreadable"]
    assert deduplicate(rows.where("reason IS NULL")).count() == 1


def test_a_missing_or_null_currency_or_merchant_is_rejected():
    good = {"event_id": "1", "merchant_id": "m1", "amount_cents": 5, "currency": "EUR",
            "occurred_at": "2026-03-01T10:00:00Z"}
    cases = [{k: v for k, v in good.items() if k != "currency"}, {**good, "currency": None},
             {k: v for k, v in good.items() if k != "merchant_id"}, {**good, "merchant_id": None}]
    values = [(json.dumps(c),) for c in cases]
    rows = classify(session("test").createDataFrame(values, "value STRING"))
    assert [r["reason"] for r in rows.collect()] == [
        "missing_currency", "missing_currency", "missing_merchant", "missing_merchant"]


def test_reconciliation_reports_every_difference():
    assert compare({"messages": 2, "duplicates": 1}, {"messages": 2}) == []
    assert compare({"messages": 2}, {"messages": 4}) == ["messages: expected 2, got 4"]
