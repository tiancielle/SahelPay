#!/bin/bash
# Lance le programme GraphX (Scala) sur le cluster, depuis le conteneur jupyter :
#   docker exec jupyter bash /workspace/graphx/run_graphx.sh
# spark-shell compile le fichier Scala a la volee (Scala 2.12, celui de Spark 3.5.3) : pas besoin de sbt.
# Pre-requis : aucune autre application Spark active (4 coeurs), partie6_preparation.ipynb execute.
set -e
/opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --name SahelPay-Partie6-GraphX \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 \
  --conf spark.blockManager.port=7079 \
  --conf spark.executor.memory=1g \
  --conf spark.cores.max=4 \
  --conf spark.sql.shuffle.partitions=8 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /workspace/graphx/SahelPayGraphX.scala \
  -i /workspace/graphx/run_graphx.scala
