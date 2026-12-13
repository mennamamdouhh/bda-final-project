# US Road Accidents: Hotspot, Risk Factor and Severity Analysis (Big Data Analytics Final Project)

End-to-end Big Data pipeline on the **US Accidents (2016-2023)** dataset using HDFS, Hadoop MapReduce (Hadoop Streaming with Python), PySpark and Spark SQL.

- Dataset: https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents (file `US_Accidents_March23.csv`, 7,728,394 records, 46 features, about 3.06 GB). The data is **not** stored in this repository (see `data/` rules in `.gitignore`).
- Environment used: Windows, Java 8, Hadoop 3.2.4 (single-node HDFS, replication factor 1), Python 3.11, PySpark 3.5.3.

## Repository structure

| Folder / file | Content |
|---|---|
| `hdfs/` | `setup_hdfs.bat` (creates the HDFS folders and uploads the raw CSV), `storage_structure.md` (storage layout, block and replication details) |
| `notebooks/Data_cleaning_hdfs.ipynb` | PySpark cleaning and feature engineering; reads the raw CSV from HDFS and writes the cleaned Parquet to HDFS |
| `notebooks/EDA_Visualization_hdfs.ipynb` | Exploratory analysis with PySpark DataFrames and Spark SQL, and 11 charts (saved in `notebooks/figures/`) |
| `notebooks/output/` | Cleaning report written by the cleaning notebook |
| `mapreduce/` | `mapper.py`, `reducer.py` (Hadoop Streaming, reducer also used as Combiner), `make_inputs.py` (builds 25%, 50%, 100% and 5x inputs), `run_mapreduce.py` (runs and times the job) |
| `performance/compare_methods.py` | Same task with Pandas, PySpark RDD and PySpark DataFrame, checked against the MapReduce output |
| `results/performance_log.csv` | Execution times of every method and input size |
| `logs/` | HDFS (`fsck`, `ls`) logs and MapReduce job logs |
| `screenshots/` | HDFS web UI and terminal screenshots |
| `requirements.txt` | Python libraries |

## HDFS layout

```
/user/bigdata/us_accidents/
    raw/US_Accidents_March23.csv          original data, never modified
    processed/accidents_clean.parquet     cleaned data (7,240,402 rows, 51 columns)
    processed/mapreduce_input/            state_input_*.txt files for the performance test
    results/mapreduce/                    MapReduce outputs
    results/spark/  results/models/
```

## Setup

1. Install Java 8, Hadoop 3.2.4 (with `winutils.exe` in `C:\hadoop\bin`) and Python 3.11.
2. Set `HADOOP_HOME=C:\hadoop` and `JAVA_HOME` to the JDK folder (without `\bin`).
3. Install the libraries: `pip install -r requirements.txt`
4. Download `US_Accidents_March23.csv` from Kaggle to `C:\bda-data\`.
5. Format the NameNode **once only**: `hdfs namenode -format`. Never format again, it erases HDFS.

## How to run (in this order)

1. Start HDFS: `start-dfs.cmd` (check with `jps`: `NameNode` and `DataNode` must appear). The web UI is at http://localhost:9870.
2. Upload the data: `hdfs\setup_hdfs.bat`, then check with `hdfs fsck /user/bigdata/us_accidents/raw -blocks`.
3. Run `notebooks/Data_cleaning_hdfs.ipynb` (about 13 minutes), then `notebooks/EDA_Visualization_hdfs.ipynb`. Before starting Jupyter, run `set HADOOP_CONF_DIR=C:\hadoop\etc\hadoop` so that Spark writes use replication factor 1.
4. MapReduce, from the `mapreduce` folder:
   - copy `state_input.txt` (one state name per line, taken from the cleaned data) into the folder, then `python make_inputs.py`
   - `python run_mapreduce.py --label 100pct`, also `--label 25pct`, `--label 50pct`, `--label x5`, `--splits 5` and `--no-combiner`
5. Comparison, from the `performance` folder: `python compare_methods.py`. Results are appended to `results/performance_log.csv`.
6. Stop Spark/Hadoop when done: `stop-dfs.cmd`.

## Notes and limitations

- HDFS runs in single-node mode with replication factor 1. Production clusters normally use 3.
- The MapReduce job runs with Hadoop's local runner (single JVM, one machine) while reading its input from and writing its output to HDFS. YARN was not used, so the timings do not represent a multi-node cluster.
- The 5x input only repeats the same data to test scalability, so its counts are 5 times the real counts.
- Pandas reads a local copy of the input files, while Hadoop and Spark read from HDFS.
- Every notebook ends with `spark.stop()`.
