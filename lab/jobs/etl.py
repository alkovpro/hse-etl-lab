"""One Spark job per UTC day. Stage a small city-level aggregate."""
import argparse
import os
import socket
import sys
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from metrics import aggregate


def observe_worker(_):
    """Keep the first task attempt visible long enough to stop its worker."""
    from pyspark import TaskContext

    attempt = TaskContext.get().attemptNumber()
    host = socket.gethostname()
    print(f"worker_demo_host={host} task_attempt={attempt}", file=sys.stderr, flush=True)
    if attempt == 0:
        time.sleep(90)
    return host


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    day = parser.parse_args().day.isoformat()
    root = Path("/lab/data")
    app_name = f"net-receipts-{day}"
    retry_demo = os.environ.get("AIRFLOW_RETRY_DEMO") == "1"
    if retry_demo:
        airflow_try = os.environ["AIRFLOW_CTX_TRY_NUMBER"]
        app_name += f"-airflow-try-{airflow_try}"
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    try:
        if retry_demo:
            print(f"airflow_try={airflow_try} spark_app_id={spark.sparkContext.applicationId}", flush=True)
            # Consume the marker before failing so Airflow's retry can finish.
            marker = Path(f"/tmp/fail-spark-stage-once-{day}")
            try:
                marker.unlink()
            except FileNotFoundError:
                pass
            else:
                raise RuntimeError("AIRFLOW_RETRY_DEMO: intentional driver failure before write")
        if os.environ.get("SPARK_WORKER_DEMO") == "1":
            context = spark.sparkContext
            context.setJobGroup("worker-demo", "Остановка воркера во время выполнения задачи")
            host = context.parallelize([0], 1).map(observe_worker).collect()[0]
            print(f"worker_demo_host={host}", flush=True)
            context.setLocalProperty("spark.jobGroup.id", None)
            context.setLocalProperty("spark.job.description", None)
        schema = "event_id STRING, event_time STRING, city STRING, kind STRING, amount_kop LONG"
        events = (spark.read.schema(schema).option("header", True)
                  .option("mode", "FAILFAST").csv(str(root / "raw" / day / "*.csv")))
        result = aggregate(events)
        result.explain()
        result.write.mode("overwrite").json(str(root / "stage" / day))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
