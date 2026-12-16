from datetime import datetime

from transforms import add_trip_metrics, flag_data_quality


def test_add_trip_metrics_converts_miles_and_duration(spark):
    trips = spark.createDataFrame(
        [(datetime(2016, 1, 1, 10, 0, 0), datetime(2016, 1, 1, 10, 30, 0), 10.0, 25.0)],
        "tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, "
        "trip_distance DOUBLE, fare_amount DOUBLE",
    )

    row = add_trip_metrics(trips).collect()[0]

    assert row.distance_km == 16.09
    assert row.duration_min == 30.0


def test_flag_data_quality_clean_trip_has_no_flags(spark):
    trips = spark.createDataFrame(
        [(15.0, 5.0, 20.0)],
        "duration_min DOUBLE, distance_km DOUBLE, fare_amount DOUBLE"
    )

    row = flag_data_quality(trips).collect()[0]

    assert row.dq_non_positive_duration is False
    assert row.dq_zero_distance is False
    assert row.dq_non_positive_fare is False


def test_flag_data_quality_reports_all_issues_at_once(spark):
    trips = spark.createDataFrame(
        [(5.0, 0.0, 0.0)],
        "duration_min DOUBLE, distance_km DOUBLE, fare_amount DOUBLE"
    )

    row = flag_data_quality(trips).collect()[0]

    assert row.dq_zero_distance is True
    assert row.dq_non_positive_fare is True
    assert row.dq_non_positive_duration is False

