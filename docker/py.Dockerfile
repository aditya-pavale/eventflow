# API + Spark streaming job (same image, different command)
FROM python:3.13-slim
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir fastapi==0.168.1 uvicorn==0.57.0 redis==8.2.1 psycopg2-binary==2.9.13 \
    prometheus_client==0.26.0 pyspark==4.3.0
# Bake the Kafka connector JARs into the image so pods need no Maven access at startup.
RUN python -c "import pyspark; from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.13:'+pyspark.__version__).getOrCreate().stop()"
WORKDIR /app
COPY api/ api/
COPY spark/ spark/
