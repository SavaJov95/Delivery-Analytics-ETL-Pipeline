# Databricks notebook source
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.fajlovi")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.bronze.dostave AS
SELECT 
    *,
    _metadata.file_name AS izvorni_fajl,
    current_timestamp() AS ucitano_u
FROM read_files(
  '/Volumes/workspace/bronze/fajlovi/dnevno/',
  format => 'csv',
  header => True
)
LIMIT 0
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.bronze.kurirske_sluzbe AS
SELECT 
    *
FROM read_files(
    '/Volumes/workspace/bronze/fajlovi/kurirske_sluzbe.json', 
    format => 'json'
)
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.bronze.zone_dostave AS
SELECT 
    *
FROM read_files(
    '/Volumes/workspace/bronze/fajlovi/zone_dostave.json', 
    format => 'json'
)
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.bronze.zone_dostave_dodatak AS
SELECT 
    *
FROM read_files(
    '/Volumes/workspace/bronze/fajlovi/zone_dostave_dodatak.csv', 
    format => 'csv',
    header => True
)
""")

# COMMAND ----------

spark.sql("""
INSERT INTO workspace.bronze.dostave
SELECT
    *,
    _metadata.file_name AS izvorni_fajl,
    current_timestamp() AS ucitano_u
FROM read_files(
    '/Volumes/workspace/bronze/fajlovi/dnevno/',
    format => 'csv',
    header => true
)
WHERE _metadata.file_name BETWEEN 'dostave_2024-01-01.csv' AND 'dostave_2024-01-07.csv'
""")

# COMMAND ----------

spark.sql("""
INSERT INTO workspace.bronze.dostave
SELECT
    r.*,
    r._metadata.file_name AS izvorni_fajl,
    current_timestamp() AS ucitano_u
FROM read_files(
    '/Volumes/workspace/bronze/fajlovi/dnevno/',
    format => 'csv',
    header => true
) AS r
WHERE NOT EXISTS (
    SELECT 1
    FROM workspace.bronze.dostave AS b
    WHERE b.izvorni_fajl = r._metadata.file_name
)
""")