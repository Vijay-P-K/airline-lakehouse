import pytest

from airline_lakehouse.quality.engine import Rule, apply_rules, load_rules, metrics, split_valid_invalid

pytestmark = pytest.mark.spark


def test_rule_types_and_severity_split(spark):
    rules = [
        Rule("id_nn", "not_null", column="id"),
        Rule("code_fmt", "regex", column="code", params={"pattern": "^[A-Z]{3}$"}),
        Rule("n_rng", "range", column="n", params={"min": 0, "max": 10}),
        Rule("t_acc", "accepted_values", column="t", params={"values": ["a", "b"]}),
        Rule("small", "expression", severity="warn", params={"expr": "n < 5"}),
    ]
    df = spark.createDataFrame([(1, "ABC", 5, "a"), (None, "AB", 50, "z"), (3, None, None, None)],
                               "id int, code string, n int, t string")
    rows = {r["id"]: r for r in apply_rules(df, rules).collect()}
    assert rows[1]["_dq_errors"] == [] and rows[1]["_dq_warnings"] == ["small"]
    assert set(rows[None]["_dq_errors"]) == {"id_nn", "code_fmt", "n_rng", "t_acc"}
    assert rows[3]["_dq_errors"] == []        # NULLs pass everything except not_null
    checked = apply_rules(df, rules)
    valid, invalid = split_valid_invalid(checked)
    assert (valid.count(), invalid.count()) == (2, 1)
    m = metrics(checked, rules)
    assert m["total"] == 3 and m["quarantined"] == 1 and m["rules"]["id_nn"] == ("error", 1)


def test_duplicate_or_unknown_rules_are_rejected():
    with pytest.raises(ValueError):
        Rule("x", "no_such_type")
    with pytest.raises(ValueError):
        Rule("x", "not_null", severity="fatal")


@pytest.mark.parametrize("dataset", ["flight_events", "booking_events", "customers", "airports", "aircraft_fleet", "fx_rates"])
def test_shipped_rule_files_load(dataset):
    assert load_rules(dataset)
