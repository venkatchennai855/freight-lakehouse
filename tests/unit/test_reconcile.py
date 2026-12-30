from collections import Counter

from freight.generator import GeneratorSettings, build
from freight.reconcile import differences, expected_counts


def test_matching_counts_have_no_differences():
    expected = expected_counts(build(GeneratorSettings()).answer_key)
    assert differences(expected, dict(expected)) == []


def test_wrong_missing_and_unexpected_counts_are_reported():
    assert differences({"a": 1, "b": 2}, {"a": 5, "c": 3}) == [
        "a: expected 1, found 5",
        "b: expected 2, found 0",
        "c: expected 0, found 3",
    ]


def test_quarantine_totals_equal_their_rules():
    expected = expected_counts(build(GeneratorSettings()).answer_key)
    rules = Counter()
    for name, count in expected.items():
        table, _, rule = name.partition(": ")
        if rule and table.endswith("_quarantine"):
            rules[table] += count
    assert rules == {table: expected[table] for table in rules}
    assert set(rules) == {"shipments_quarantine", "tracking_events_quarantine"}
