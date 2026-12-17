# Databricks notebook source
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.silver.dostave AS
SELECT
    delivery_id, courier_id, pickup_datetime, 
    dropoff_datetime, package_count, delivery_distance, 
    pickup_location_id, dropoff_location_id, payment_type, 
    delivery_fee, handling_fee, extra_fee, order_value,
    (unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime)) / 60 AS trajanje_min
FROM workspace.bronze.dostave
LIMIT 0
""")

# COMMAND ----------

spark.sql("""
MERGE INTO workspace.silver.dostave AS t
USING (
    SELECT DISTINCT
    delivery_id, courier_id, pickup_datetime, 
    dropoff_datetime, package_count, delivery_distance, 
    pickup_location_id, dropoff_location_id, payment_type, 
    delivery_fee, handling_fee, extra_fee, order_value,
    (unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime)) / 60 AS trajanje_min
    FROM workspace.bronze.dostave
    WHERE (package_count != 0 OR package_count IS NULL) AND 
        delivery_fee >= 0 AND 
        delivery_distance > 0 AND delivery_distance <= 100 AND 
        pickup_datetime < dropoff_datetime AND delivery_id IS NOT NULL
) AS s
ON t.delivery_id = s.delivery_id
WHEN MATCHED THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.zone_dostave AS
SELECT 
    location_id, 
    region, 
    zone
FROM workspace.bronze.zone_dostave
UNION
SELECT 
    location_id, 
    region, 
    zone
FROM workspace.bronze.zone_dostave_dodatak
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.kurirske_sluzbe AS 
SELECT
    courier_id,
    naziv,
    obecano_vreme_min
FROM workspace.bronze.kurirske_sluzbe
""")