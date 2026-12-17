# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql import Window

# COMMAND ----------

df_silver = spark.table("workspace.silver.dostave")

df_gold_po_danu = df_silver.groupBy(F.to_date('pickup_datetime').alias('datum')).agg(
    F.count('*').alias('broj_dostava'),
    F.round(F.sum('order_value'), 0).cast('int').alias('vrednost_porudžbine')
).sort('vrednost_porudžbine', ascending=False)

df_gold_po_danu.write.mode('overwrite').saveAsTable('workspace.gold.dostave_po_danu')

for row in df_gold_po_danu.take(3):
    print(f"{row['datum']}: {row['broj_dostava']} dostava, {row['vrednost_porudžbine']} din")
    print(f"Dan u nedelji: {(row['datum']).isoweekday()}")
# Najvise dostava i najveca vrednost tih dostava je petkom (5)

# COMMAND ----------

df_gold_region_sluzba = spark.sql("""
SELECT 
     z.region,
     k.naziv AS sluzba,
     COUNT(*) AS broj_dostava,
     ROUND(AVG(d.trajanje_min), 1) AS prosecno_trajanje_min,
     CAST(ROUND(SUM(CASE WHEN d.trajanje_min > k.obecano_vreme_min THEN 1 ELSE 0 END) / COUNT(*) * 100.0, 1) AS DECIMAL (10, 1)) AS procenat_zakasnelih_dostava
FROM workspace.silver.dostave d
JOIN workspace.silver.kurirske_sluzbe k
ON d.courier_id = k.courier_id
JOIN  workspace.silver.zone_dostave z
ON d.pickup_location_id = z.location_id
GROUP BY 
     z.region,
     k.naziv
""")

df_gold_region_sluzba.write.mode('overwrite').saveAsTable('workspace.gold.dostave_po_regionu')

df_najvece_kasnjenje = df_gold_region_sluzba.orderBy(F.desc('procenat_zakasnelih_dostava'))
print(f"Gold po regionu: {df_najvece_kasnjenje.count()} redova")
for row in df_najvece_kasnjenje.take(3):
    print(f"{row['region']}, {row['sluzba']}: {row['procenat_zakasnelih_dostava']}% kasnih, prosek {row['prosecno_trajanje_min']} min")

window_group = Window.partitionBy('region').orderBy(F.desc('procenat_zakasnelih_dostava'))
df_najvece_kasnjenje.withColumn('rank', F.rank().over(window_group)).select("region", "sluzba", 'rank', "procenat_zakasnelih_dostava").show()
# Sluzba Kompas kasni vise nego Strela i to u svakom od regiona koji imamo.