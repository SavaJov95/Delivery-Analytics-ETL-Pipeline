# Databricks notebook source
gold_input_checks = [
    {
        "name": "Courier ID NOT NULL",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver_proba.kurirske_sluzbe
            WHERE courier_id IS NULL
        """
    },

    {
        "name": "Unique courier ID",
        "query": """
            SELECT COALESCE(SUM(cnt - 1), 0) AS failures
            FROM (
                SELECT COUNT(*) AS cnt
                FROM workspace.silver_proba.kurirske_sluzbe
                WHERE courier_id IS NOT NULL
                GROUP BY courier_id
                HAVING COUNT(*) > 1
            )
        """
    },

    {
        "name": "Location ID NOT NULL",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver_proba.zone_dostave
            WHERE location_id IS NULL
        """
    },

    {
        "name": "Unique location ID",
        "query": """
            SELECT COALESCE(SUM(cnt - 1), 0) AS failures
            FROM (
                SELECT COUNT(*) AS cnt
                FROM workspace.silver_proba.zone_dostave
                WHERE location_id IS NOT NULL
                GROUP BY location_id
                HAVING COUNT(*) > 1
            )
        """
    }

]

# COMMAND ----------

gold_input_checks.extend([
    {
        "name": "Every delivery has a courier",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver_proba.dostave d
            LEFT ANTI JOIN workspace.silver_proba.kurirske_sluzbe k
                ON d.courier_id = k.courier_id
        """
    },

    {
        "name": "Every delivery has a location",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver_proba.dostave d
            LEFT ANTI JOIN workspace.silver_proba.zone_dostave z
                ON d.pickup_location_id = z.location_id
        """
    }
])

# COMMAND ----------

gold_input_details = {
    "Courier ID NOT NULL": """
        SELECT *
        FROM workspace.silver_proba.kurirske_sluzbe
        WHERE courier_id IS NULL
    """,

    "Unique courier ID": """
        SELECT k.*, x.occurrences
        FROM workspace.silver_proba.kurirske_sluzbe k
        JOIN (
            SELECT courier_id, COUNT(*) AS occurrences
            FROM workspace.silver_proba.kurirske_sluzbe
            WHERE courier_id IS NOT NULL
            GROUP BY courier_id
            HAVING COUNT(*) > 1
        ) x
        ON k.courier_id = x.courier_id
    """,

    "Location ID NOT NULL": """
        SELECT *
        FROM workspace.silver_proba.zone_dostave
        WHERE location_id IS NULL
    """,

    "Unique location ID": """
        SELECT z.*, x.occurrences
        FROM workspace.silver_proba.zone_dostave z
        JOIN (
            SELECT location_id, COUNT(*) AS occurrences
            FROM workspace.silver_proba.zone_dostave
            WHERE location_id IS NOT NULL
            GROUP BY location_id
            HAVING COUNT(*) > 1
        ) x
        ON z.location_id = x.location_id
    """,

    "Every delivery has a courier": """
        SELECT d.delivery_id, d.courier_id
        FROM workspace.silver_proba.dostave d
        LEFT ANTI JOIN workspace.silver_proba.kurirske_sluzbe k
            ON d.courier_id = k.courier_id
    """,

    "Every delivery has a location": """
        SELECT d.delivery_id, d.pickup_location_id
        FROM workspace.silver_proba.dostave d
        LEFT ANTI JOIN workspace.silver_proba.zone_dostave z
            ON d.pickup_location_id = z.location_id
    """
}

# COMMAND ----------

input_results = []

for check in gold_input_checks:
    failures = spark.sql(
        check["query"]
    ).first()["failures"]

    status = "PASS" if failures == 0 else "FAIL"

    input_results.append((
        check["name"],
        failures,
        status
    ))

display(
    spark.createDataFrame(
        input_results,
        ["check_name", "failed_records", "status"]
    )
)

# COMMAND ----------

failed_checks = [
    row for row in input_results
    if row[1] > 0
]

if failed_checks:

    for check_name, failures, status in failed_checks:

        print(f"FAILED CHECK: {check_name}")
        print(f"Number of failures: {failures}")

        display(
            spark.sql(
                gold_input_details[check_name]
            ).limit(20)
        )

    raise Exception(
        f"Gold input validation failed: {len(failed_checks)} checks."
    )

else:
    print("All Gold input checks passed!")