from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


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


def add_borough(trips: DataFrame) -> DataFrame:
    """
    Add borough based on pickup_zip.
    """

    return trips.withColumn(
        "pickup_borough",
        F.when(F.col("pickup_zip").isNull(), "Unknown")
        .when(F.col("pickup_zip").between(10001, 10282), "Manhattan")
        .when(F.col("pickup_zip").between(11201, 11256), "Brooklyn")
        .when(F.col("pickup_zip").between(10451, 10475), "Bronx")
        .when(F.col("pickup_zip").between(10301, 10314), "Staten Island")
        .when(F.col("pickup_zip").between(11001, 11697), "Queens")
        .when(F.col("pickup_zip").between(7000, 8999), "New Jersey")
        .otherwise("Other"),
    )


def daily_borough_report(trips: DataFrame) -> DataFrame:
    """
    Trips aggregated by pickup_day and pickup_borough,
    with trips count, revenue and avg distance km.
    It calculates share of day as a fraction of the day's trips (0–1)
    and trips change as a difference from the previous day with data.
    """

    day_w = Window.partitionBy(F.col("pickup_day"))

    borough_w = Window.partitionBy(F.col("pickup_borough")).orderBy(F.col("pickup_day"))
    return (
        trips.filter(F.col("is_valid"))
        .groupBy(F.col("pickup_day"), F.col("pickup_borough"))
        .agg(
            F.count("*").alias("trips_count"),
            F.sum(F.col("fare")).alias("revenue"),
            F.round(F.avg(F.col("distance_km")), 2).alias("avg_distance_km"),
        )
        .withColumn(
            "share_of_day",
            F.round(F.col("trips_count") / F.sum(F.col("trips_count")).over(day_w), 4),
        )
        .withColumn("prev_day_trips", F.lag(F.col("trips_count")).over(borough_w))
        .withColumn("trips_change", F.col("trips_count") - F.col("prev_day_trips"))
    )
