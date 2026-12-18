from datetime import date, datetime
from decimal import Decimal

import pytest
from taxi_pipeline import add_borough, clean_trips, daily_borough_report

TRIPS_SCHEMA = (
    "tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, "
    "trip_distance DOUBLE, fare_amount DOUBLE, pickup_zip INT"
)


def make_trips(spark, rows):
    return spark.createDataFrame(rows, TRIPS_SCHEMA)


def test_clean_trips_valid_nj_trip(spark):
    """
    A valid trip from New Jersey keeps the leading zero and a decimal fare.
    """

    trips = make_trips(
        spark,
        [(datetime(2026, 12, 17, 12, 0, 0), datetime(2026, 12, 17, 12, 20, 0), 10.0, 35.50, 7008)],
    )

    row = clean_trips(trips).collect()[0]

    assert row.pickup_zip_code == "07008"
    assert row.fare == Decimal("35.50")
    assert row.duration_min == 20.0
    assert row.is_valid is True


def test_clean_trips_null_fare_is_invalid(spark):
    """Trips with Null fare are invalid"""

    trips = make_trips(
        spark,
        [(datetime(2026, 12, 17, 12, 0, 0), datetime(2026, 12, 17, 12, 20, 0), 10.0, None, 7008)],
    )

    row = clean_trips(trips).collect()[0]

    assert row.dq_non_positive_fare is None
    assert row.is_valid is False


@pytest.mark.parametrize(
    ("zip_code", "expected"),
    [
        (10001, "Manhattan"),
        (10282, "Manhattan"),
        (11201, "Brooklyn"),
        (11300, "Queens"),
        (7008, "New Jersey"),
        (None, "Unknown"),
        (10283, "Other"),
        (90210, "Other"),
    ],
)
def test_add_borough(spark, zip_code, expected):
    trips = spark.createDataFrame([(zip_code,)], "pickup_zip INT")
    assert add_borough(trips).collect()[0].pickup_borough == expected


REPORT_SCHEMA = (
    "pickup_day DATE, pickup_borough STRING, fare DECIMAL(10,2), "
    "distance_km DOUBLE, is_valid BOOLEAN"
)


def test_daily_borough_report_counts_only_valid_trips(spark):
    day = date(2026, 12, 17)
    trips = spark.createDataFrame(
        [
            (day, "Manhattan", Decimal("10.00"), 2.0, True),
            (day, "Manhattan", Decimal("20.00"), 4.0, True),
            (day, "Manhattan", Decimal("30.00"), 6.0, True),
            (day, "Queens", Decimal("15.00"), 5.0, True),
            (day, "Queens", Decimal("500.00"), 1.0, False),
        ],
        REPORT_SCHEMA,
    )
    rows = {r.pickup_borough: r for r in daily_borough_report(trips).collect()}

    assert len(rows) == 2

    assert rows["Manhattan"].trips_count == 3
    assert rows["Manhattan"].revenue == Decimal("60.00")
    assert rows["Manhattan"].avg_distance_km == 4.0
    assert rows["Manhattan"].share_of_day == 0.75

    assert rows["Queens"].trips_count == 1
    assert rows["Queens"].revenue == Decimal("15.00")
    assert rows["Queens"].avg_distance_km == 5.0
    assert rows["Queens"].share_of_day == 0.25


def test_daily_borough_report_day_over_day_change(spark):
    d17 = date(2026, 12, 17)
    d18 = date(2026, 12, 18)
    trips = spark.createDataFrame(
        [
            (d17, "Manhattan", Decimal("10.00"), 2.0, True),
            (d17, "Manhattan", Decimal("10.00"), 2.0, True),
            (d17, "Queens", Decimal("10.00"), 2.0, True),
        ]
        + [(d18, "Manhattan", Decimal("10.00"), 2.0, True)] * 5,
        REPORT_SCHEMA,
    )

    rows = {(r.pickup_day, r.pickup_borough): r for r in daily_borough_report(trips).collect()}

    assert len(rows) == 3

    first = rows[(d17, "Manhattan")]
    assert first.trips_count == 2
    assert first.prev_day_trips is None
    assert first.trips_change is None

    second = rows[(d18, "Manhattan")]
    assert second.trips_count == 5
    assert second.prev_day_trips == 2
    assert second.trips_change == 3
    assert second.share_of_day == 1.0

    queens = rows[(d17, "Queens")]
    assert queens.prev_day_trips is None
