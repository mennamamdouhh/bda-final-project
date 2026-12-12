\# HDFS Storage Structure



/user/bigdata/us\_accidents/

\- raw/US\_Accidents\_March23.csv : original data, unchanged

\- processed/ : cleaned data

\- results/mapreduce/, results/spark/, results/models/ : outputs



\- File size: 3,058,183,727 bytes

\- Block size: 128 MB

\- Number of blocks: 23

\- Replication factor: 1 (single DataNode)

\- fsck status: HEALTHY



\## Processed data (output of the cleaning notebook)

\- Path: /user/bigdata/us\_accidents/processed/accidents\_clean.parquet

\- Format: Parquet, Snappy-compressed, 64 part files

\- Size: 446.3 MB (468,012,107 bytes)

\- Rows: 7,240,402 | Columns: 51

\- Replication factor: 1

