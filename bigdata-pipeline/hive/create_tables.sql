CREATE DATABASE IF NOT EXISTS ecom;
USE ecom;

DROP TABLE IF EXISTS events;

CREATE EXTERNAL TABLE events (
  eventTime STRING,
  eventType STRING,
  userId STRING,
  sessionId STRING,
  productId STRING,
  price DOUBLE,
  device STRING,
  event_ts TIMESTAMP
)
PARTITIONED BY (event_date DATE, event_hour INT)
STORED AS PARQUET
LOCATION 'hdfs:///datalake/ecom/events_parquet';

MSCK REPAIR TABLE events;
