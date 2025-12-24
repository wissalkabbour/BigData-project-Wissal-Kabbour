#!/usr/bin/env bash
set -e
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --class EcomStreamingToHDFS \
  /opt/spark/work-dir/EcomStreamingToHDFS.scala
