"""
Same task (count accidents per state) with Pandas, PySpark RDD and PySpark
DataFrame, on the SAME input files used for Hadoop MapReduce. Each method is
timed (median of N runs), checked against the MapReduce output, and appended to
results/performance_log.csv next to the MapReduce rows.

Run from the performance folder (HDFS must be running):
    python compare_methods.py
Options:  --labels 25pct 50pct 100pct x5   --repeats 3   --source hdfs|local
"""
import argparse
import csv
import datetime
import os
import statistics
import subprocess
import sys
import time

HADOOP_HOME = r"C:\hadoop"
JAVA_HOME = r"C:\JAVA\jdk-1.8"
HDFS_URI = "hdfs://localhost:9000"
INPUT_DIR = "/user/bigdata/us_accidents/processed/mapreduce_input"
MR_OUT_DIR = "/user/bigdata/us_accidents/results/mapreduce"

HERE = os.path.dirname(os.path.abspath(__file__))
LOCAL_INPUTS = os.path.join(HERE, "..", "mapreduce", "inputs")
PERF_CSV = os.path.join(HERE, "..", "results", "performance_log.csv")
HDFS_CMD = os.path.join(HADOOP_HOME, "bin", "hdfs.cmd")

if os.name == "nt":                      # Windows setup used in this project
    os.environ["HADOOP_HOME"] = HADOOP_HOME
    os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def mapreduce_counts(label):
    """Counts produced earlier by the Hadoop MapReduce job (for correctness check)."""
    out = f"{MR_OUT_DIR}/state_counts_{label}_s1/part-*"
    try:
        res = subprocess.run([HDFS_CMD, "dfs", "-cat", out], capture_output=True,
                             text=True, env=os.environ.copy())
    except OSError:
        return None
    if res.returncode != 0:
        return None
    counts = {}
    for line in res.stdout.splitlines():
        if line.strip():
            k, v = line.split("\t")
            counts[k] = int(v)
    return counts


def timed(fn, repeats):
    times, result = [], None
    for _ in range(repeats):
        t0 = time.perf_counter()
        result = fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), times, result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--labels", nargs="+", default=["25pct", "50pct", "100pct", "x5"])
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--source", choices=["hdfs", "local"], default="hdfs",
                    help="where Spark reads from (Pandas always reads the local copy)")
    a = ap.parse_args()

    import pandas as pd
    from operator import add
    from pyspark.sql import SparkSession, functions as F

    spark = (SparkSession.builder.appName("Compare_Methods").master("local[*]")
             .config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext

    def spark_path(label):
        if a.source == "hdfs":
            return f"{HDFS_URI}{INPUT_DIR}/state_input_{label}.txt"
        return "file:///" + os.path.abspath(
            os.path.join(LOCAL_INPUTS, f"state_input_{label}.txt")).replace("\\", "/")

    def pandas_run(path):
        s = pd.read_csv(path, header=None, names=["State"], dtype=str,
                        skip_blank_lines=True)["State"].str.strip().str.upper()
        return s[s != ""].value_counts().to_dict()

    def rdd_run(path):
        return dict(sc.textFile(path).map(lambda x: x.strip().upper())
                    .filter(lambda x: x != "").map(lambda x: (x, 1))
                    .reduceByKey(add).collect())

    def df_run(path):
        df = spark.read.text(path).select(F.upper(F.trim("value")).alias("State"))
        return {r["State"]: r["count"] for r in
                df.filter(F.col("State") != "").groupBy("State").count().collect()}

    # warm-up so JVM/Python worker start-up is not charged to the first timed run
    warm = os.path.join(LOCAL_INPUTS, "state_input_25pct.txt")
    rdd_run(spark_path("25pct")); df_run(spark_path("25pct")); pandas_run(warm)

    new_file = not os.path.exists(PERF_CSV)
    os.makedirs(os.path.dirname(PERF_CSV), exist_ok=True)
    rows_out = []
    for label in a.labels:
        local_file = os.path.join(LOCAL_INPUTS, f"state_input_{label}.txt")
        reference = mapreduce_counts(label)
        methods = [("Pandas (read_csv + value_counts)", pandas_run, local_file),
                   ("PySpark RDD (reduceByKey)", rdd_run, spark_path(label)),
                   ("PySpark DataFrame (groupBy.count)", df_run, spark_path(label))]
        for name, fn, path in methods:
            med, times, res = timed(lambda: fn(path), a.repeats)
            rows = sum(res.values())
            if reference is not None:
                ok = (res == reference)
            else:
                ok = None   # MapReduce output not available for comparison
            print(f"{label:>6} | {name:<36} | median {med:7.2f}s "
                  f"(runs: {', '.join(f'{t:.2f}' for t in times)}) | rows {rows:,} | "
                  f"matches MapReduce: {ok}")
            rows_out.append([datetime.datetime.now().isoformat(timespec="seconds"),
                             name, label, rows,
                             "local[*]" if "Spark" in name else 1,
                             "n/a", round(med, 2), ok])

    with open(PERF_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["timestamp", "method", "input_label", "rows", "map_tasks",
                        "combiner", "seconds", "result_matches_input"])
        w.writerows(rows_out)
    print(f"\nAdded {len(rows_out)} rows to {os.path.normpath(PERF_CSV)}")
    spark.stop()
    print("Spark session stopped.")


if __name__ == "__main__":
    main()
