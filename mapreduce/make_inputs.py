"""
Build the input files for the scalability test from state_input.txt and upload
them to HDFS (replication 1).

    state_input_25pct.txt  first 25% of the lines
    state_input_50pct.txt  first 50% of the lines
    state_input_100pct.txt all lines (7,240,402)
    state_input_x5.txt     the full file repeated 5 times (scalability test only)

Run from the mapreduce folder (HDFS must be running):  python make_inputs.py
"""
import os
import subprocess

HADOOP_HOME = r"C:\hadoop"
JAVA_HOME = r"C:\JAVA\jdk-1.8"
HDFS = os.path.join(HADOOP_HOME, "bin", "hdfs.cmd")
HDFS_DIR = "/user/bigdata/us_accidents/processed/mapreduce_input"
HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "state_input.txt")
OUT = os.path.join(HERE, "inputs")


def main():
    os.makedirs(OUT, exist_ok=True)
    with open(SRC, "rb") as f:
        total = sum(1 for _ in f)
    limits = {"25pct": total // 4, "50pct": total // 2, "100pct": total}
    files = {k: open(os.path.join(OUT, f"state_input_{k}.txt"), "wb") for k in limits}
    written = {k: 0 for k in limits}
    with open(SRC, "rb") as f:
        for line in f:
            for k, lim in limits.items():
                if written[k] < lim:
                    files[k].write(line)
                    written[k] += 1
    for fh in files.values():
        fh.close()

    full = os.path.join(OUT, "state_input_100pct.txt")
    with open(os.path.join(OUT, "state_input_x5.txt"), "wb") as out:
        for _ in range(5):
            with open(full, "rb") as src:
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk:
                        break
                    out.write(chunk)

    print("Local files created:")
    for name in sorted(os.listdir(OUT)):
        p = os.path.join(OUT, name)
        print(f"  {name}: {os.path.getsize(p):,} bytes")

    env = os.environ.copy()
    env["HADOOP_HOME"], env["JAVA_HOME"] = HADOOP_HOME, JAVA_HOME
    subprocess.run([HDFS, "dfs", "-mkdir", "-p", HDFS_DIR], env=env, check=True)
    for name in sorted(os.listdir(OUT)):
        subprocess.run([HDFS, "dfs", "-D", "dfs.replication=1", "-put", "-f",
                        os.path.join(OUT, name), f"{HDFS_DIR}/{name}"], env=env, check=True)
    print(subprocess.run([HDFS, "dfs", "-ls", "-h", HDFS_DIR], env=env,
                         capture_output=True, text=True).stdout)


if __name__ == "__main__":
    main()
