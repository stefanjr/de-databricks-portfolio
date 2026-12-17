from datetime import datetime
from decimal import Decimal

import pytest
from taxi_pipeline import add_borough, clean_trips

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
