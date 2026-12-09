from pyspark.sql import functions as F


def aggregate(events):
    unique = events.dropDuplicates(["event_id"])
    signed = F.when(F.col("kind") == "refund", -F.col("amount_kop")).otherwise(
        F.col("amount_kop")
    )
    return unique.groupBy("city").agg(
        F.count("*").alias("operations"), F.sum(signed).alias("net_kop")
    )
