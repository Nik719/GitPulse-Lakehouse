from datetime import date

import pytest

from gitpulse.download import hour_file_name, iter_hours, month_bounds, parse_hours


def test_hour_file_name_has_no_leading_zero():
    assert hour_file_name(date(2025, 1, 5), 3) == "2025-01-05-3.json.gz"
    assert hour_file_name(date(2025, 1, 5), 23) == "2025-01-05-23.json.gz"


@pytest.mark.parametrize("spec,expected", [
    ("all", list(range(24))),
    ("0,6,12,18", [0, 6, 12, 18]),
    ("9-11", [9, 10, 11]),
    ("1,3-4", [1, 3, 4]),
])
def test_parse_hours(spec, expected):
    assert parse_hours(spec) == expected


def test_parse_hours_rejects_out_of_range():
    with pytest.raises(ValueError):
        parse_hours("0,24")


def test_month_bounds_handles_leap_year():
    assert month_bounds("2024-02") == (date(2024, 2, 1), date(2024, 2, 29))


def test_iter_hours_counts():
    assert len(iter_hours(date(2025, 1, 1), date(2025, 1, 3), [0, 12])) == 6
