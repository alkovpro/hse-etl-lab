from pyspark.sql import functions as F


def aggregate(events):
    # Return one row per city: city, operations, net_kop.
    # A refund has a positive input amount and a negative contribution.
    raise NotImplementedError("Реализуйте расчёт по условию семинара")
