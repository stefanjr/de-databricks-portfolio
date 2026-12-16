from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_trip_metrics(trips: DataFrame) -> DataFrame:
    """Add distance in km and trip duration in minutes."""
    duration_sec = F.col("tpep_dropoff_datetime").cast("long") - F.col(
        "tpep_pickup_datetime"
    ).cast("long")
    return trips.withColumn(
        "distance_km", F.round(F.col("trip_distance") * 1.609, 2)
    ).withColumn("duration_min", F.round(duration_sec / 60, 2))


def flag_data_quality(trips: DataFrame) -> DataFrame:
    """Add boolean data-quality flags (wzorzec z dnia 10)."""
    return (
        trips
        .withColumn("dq_non_positive_duration", F.col("duration_min") <= 0)
        .withColumn("dq_zero_distance", F.col("distance_km") == 0)
        .withColumn("dq_non_positive_fare", F.col("fare_amount") <= 0)
    )
