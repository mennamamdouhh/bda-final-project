"""
Run the state-count Hadoop Streaming job (mapper.py + reducer.py) on HDFS,
time it, verify the result, and append one row to results/performance_log.csv.

Usage (from the mapreduce folder, HDFS must be running):
    python run_mapreduce.py --label 100pct --input-name state_input.txt
    python run_mapreduce.py --label 100pct --input-name state_input.txt --splits 5
    python run_mapreduce.py --label 100pct --input-name state_input.txt --no-combiner
"""
import argparse
import csv
import datetime
import math
import os
import subprocess
import sys
import time

# ---- environment (edit only if your install paths differ) -------------------
HADOOP_HOME = r"C:\hadoop"
JAVA_HOME = r"C:\JAVA\jdk-1.8"
STREAMING_JAR = os.path.join(HADOOP_HOME, "share", "hadoop", "tools", "lib",
                             "hadoop-streaming-3.2.4.jar")
HADOOP = os.path.join(HADOOP_HOME, "bin", "hadoop.cmd")
HDFS = os.path.join(HADOOP_HOME, "bin", "hdfs.cmd")
BASE = "/user/bigdata/us_accidents"
INPUT_DIR = BASE + "/processed/mapreduce_input"
OUTPUT_DIR = BASE + "/results/mapreduce"

HERE = os.path.dirname(os.path.abspath(__file__))
MAPPER = os.path.join(HERE, "mapper.py")
REDUCER = os.path.join(HERE, "reducer.py")
LOG_DIR = os.path.join(HERE, "..", "logs")
RESULTS_DIR = os.path.join(HERE, "..", "results")
PERF_CSV = os.path.join(RESULTS_DIR, "performance_log.csv")


def make_env():
    env = os.environ.copy()
    env["HADOOP_HOME"] = HADOOP_HOME   # override values that may end with \bin
    env["JAVA_HOME"] = JAVA_HOME
    return env


def hdfs(*args, check=True):
    res = subprocess.run([HDFS, *args], capture_output=True, text=True, env=make_env())
    if check and res.returncode != 0:
        raise RuntimeError(f"hdfs {' '.join(args)} failed:\n{res.stderr}")
    return res.stdout


def count_lines_in_hdfs(path):
    """Count lines of an HDFS text file by streaming it (no full load in memory)."""
    p = subprocess.Popen([HDFS, "dfs", "-cat", path], stdout=subprocess.PIPE,
                         env=make_env())
    n = 0
    for _ in p.stdout:
        n += 1
    p.wait()
    return n


def parse_counts(text):
    counts = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        state, num = line.split("\t", 1)
        counts[state] = int(num)
    return counts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True, help="e.g. 25pct, 50pct, 100pct, x5")
    ap.add_argument("--input-name", help="file name inside mapreduce_input "
                    "(default: state_input_<label>.txt)")
    ap.add_argument("--splits", type=int, default=1, help="number of parallel map tasks")
    ap.add_argument("--no-combiner", action="store_true")
    a = ap.parse_args()

    input_name = a.input_name or f"state_input_{a.label}.txt"
    in_path = f"{INPUT_DIR}/{input_name}"
    tag = f"{a.label}_s{a.splits}" + ("_nocomb" if a.no_combiner else "")
    out_path = f"{OUTPUT_DIR}/state_counts_{tag}"
    os.makedirs(LOG_DIR, exist_ok=True)
    os.makedirs(RESULTS_DIR, exist_ok=True)

    size = int(hdfs("dfs", "-du", in_path).split()[0])
    max_split = math.ceil(size / a.splits)
    hdfs("dfs", "-rm", "-r", "-f", out_path, check=False)

    py = sys.executable
    cmd = [HADOOP, "jar", STREAMING_JAR,
           "-D", "mapreduce.framework.name=local",
           "-D", f"mapreduce.input.fileinputformat.split.maxsize={max_split}",
           "-D", f"mapreduce.local.map.tasks.maximum={a.splits}",
           "-D", "dfs.replication=1",
           "-mapper", f"{py} {MAPPER}"]
    if not a.no_combiner:
        cmd += ["-combiner", f"{py} {REDUCER}"]
    cmd += ["-reducer", f"{py} {REDUCER}", "-input", in_path, "-output", out_path]

    log_path = os.path.join(LOG_DIR, f"mapreduce_{tag}.log")
    print(f"Input : {in_path} ({size:,} bytes)")
    print(f"Output: {out_path}")
    print(f"Map tasks (splits): {a.splits} | combiner: {not a.no_combiner}")
    print("Running job... (silent until done; output goes to the log file)")
    t0 = time.perf_counter()
    with open(log_path, "w", encoding="utf-8") as log:
        job = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, env=make_env())
    seconds = time.perf_counter() - t0

    if job.returncode != 0:
        print(f"JOB FAILED (exit code {job.returncode}). See {log_path}")
        sys.exit(1)

    counts = parse_counts(hdfs("dfs", "-cat", out_path + "/part-*"))
    total = sum(counts.values())
    rows = count_lines_in_hdfs(in_path)
    ok = (total == rows)

    print(f"\nFinished in {seconds:.1f} seconds")
    print(f"States found: {len(counts)} | sum of counts: {total:,} | input rows: {rows:,}"
          f" -> {'OK, they match' if ok else 'MISMATCH!'}")
    for s, n in sorted(counts.items(), key=lambda kv: -kv[1])[:5]:
        print(f"  {s}\t{n:,}")

    new_file = not os.path.exists(PERF_CSV)
    with open(PERF_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["timestamp", "method", "input_label", "rows", "map_tasks",
                        "combiner", "seconds", "result_matches_input"])
        w.writerow([datetime.datetime.now().isoformat(timespec="seconds"),
                    "MapReduce (Hadoop Streaming, local runner)", a.label, rows,
                    a.splits, not a.no_combiner, round(seconds, 2), ok])
    print(f"Row added to {os.path.normpath(PERF_CSV)}")


if __name__ == "__main__":
    main()
