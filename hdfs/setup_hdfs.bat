@echo off
call hdfs dfs -mkdir -p /user/bigdata/us_accidents/raw /user/bigdata/us_accidents/processed /user/bigdata/us_accidents/results/mapreduce /user/bigdata/us_accidents/results/spark /user/bigdata/us_accidents/results/models
call hdfs dfs -put -f C:\bda-data\US_Accidents_March23.csv /user/bigdata/us_accidents/raw/
call hdfs dfs -ls -R -h /user/bigdata/us_accidents