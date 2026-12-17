from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_trips(trips: DataFrame) -> DataFrame:
    """
    Add trip metrics, typed fare, zero-padded zip code, data-quality flags and is_valid.”
    Trips with unknown quality flags (null inputs) are treated as invalid.
    """

    return (
        trips.withColumn("pickup_day", F.to_date(F.col("tpep_pickup_datetime")))
        .withColumn("distance_km", F.round(F.col("trip_distance") * 1.609, 2))
        .withColumn(
            "duration_min",
            F.round(
                (
                    F.col("tpep_dropoff_datetime").cast("long")
                    - F.col("tpep_pickup_datetime").cast("long")
                )
                / 60,
                2,
            ),
        )
        .withColumn("fare", F.col("fare_amount").cast("decimal(10, 2)"))
        .withColumn("pickup_zip_code", F.lpad(F.col("pickup_zip").cast("string"), 5, "0"))
        .withColumn("dq_non_positive_duration", F.col("duration_min") <= 0)
        .withColumn("dq_zero_distance", F.col("distance_km") == 0)
        .withColumn("dq_non_positive_fare", F.col("fare_amount") <= 0)
        .withColumn(
            "is_valid",
            ~(
                F.coalesce(F.col("dq_non_positive_duration"), F.lit(True))
                | F.coalesce(F.col("dq_zero_distance"), F.lit(True))
                | F.coalesce(F.col("dq_non_positive_fare"), F.lit(True))
            ),
        )
    )
