# Databricks notebook source
checks = [
    {
        "name": "Table not empty",
        "query": """
            SELECT
                CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS failures
            FROM workspace.silver.dostave
        """
    },

    {
        "name": "delivery_id NOT NULL",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver.dostave
            WHERE delivery_id IS NULL
        """
    },

    {
        "name": "Unique delivery_id",
        "query": """
            SELECT COALESCE(SUM(cnt - 1), 0) AS failures
            FROM (
                SELECT COUNT(*) AS cnt
                FROM workspace.silver.dostave
                GROUP BY delivery_id
                HAVING COUNT(*) > 1
            )
        """
    },

    {
        "name": "Valid delivery_fee",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver.dostave
            WHERE delivery_fee IS NULL OR delivery_fee < 0
        """
    },

    {
        "name": "Valid package_count",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver.dostave
            WHERE package_count = 0
        """
    },

    {
        "name": "Valid delivery_distance",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver.dostave
            WHERE delivery_distance IS NULL
                OR delivery_distance <= 0
                OR delivery_distance > 100
        """
    },

    {
        "name": "Valid delivery timestamps and duration",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.silver.dostave
            WHERE pickup_datetime IS NULL
                OR dropoff_datetime IS NULL
                OR pickup_datetime >= dropoff_datetime
                OR trajanje_min IS NULL
                OR trajanje_min <= 0
        """
    }

]

# COMMAND ----------

results = []

for check in checks:
    failures = spark.sql(
        check["query"]
    ).first()["failures"]

    status = "PASS" if failures == 0 else "FAIL"

    results.append((
        check["name"],
        failures,
        status
    ))

# COMMAND ----------

df_dq_report = spark.createDataFrame(
    results,
    ["check_name", "failed_records", "status"]
)

display(df_dq_report)

# COMMAND ----------

failure_details = {
    "Table not empty": None,

    "delivery_id NOT NULL": """
        SELECT *
        FROM workspace.silver.dostave
        WHERE delivery_id IS NULL
    """,

    "Unique delivery_id": """
        WITH duplicates AS (
            SELECT
                delivery_id,
                COUNT(*) AS occurrences
            FROM workspace.silver.dostave
            GROUP BY delivery_id
            HAVING COUNT(*) > 1
        )

        SELECT
            d.*,
            x.occurrences
        FROM workspace.silver.dostave d
        JOIN duplicates x
            ON d.delivery_id = x.delivery_id
        ORDER BY d.delivery_id
    """,

    "Valid delivery_fee": """
        SELECT *
        FROM workspace.silver.dostave
        WHERE delivery_fee IS NULL OR delivery_fee < 0
    """,

    "Valid package_count": """
        SELECT *
        FROM workspace.silver.dostave
        WHERE package_count = 0
    """,

    "Valid delivery_distance": """
        SELECT *
        FROM workspace.silver.dostave
        WHERE delivery_distance IS NULL
            OR delivery_distance <= 0
            OR delivery_distance > 100
    """,

    "Valid delivery timestamps and duration": """
        SELECT *
        FROM workspace.silver.dostave
        WHERE pickup_datetime IS NULL
            OR dropoff_datetime IS NULL
            OR pickup_datetime >= dropoff_datetime
            OR trajanje_min IS NULL
            OR trajanje_min <= 0
    """
}

# COMMAND ----------

failed_checks = [
    result for result in results
    if result[1] > 0
]

if failed_checks:
    print(f"Data Quality FAILED: {len(failed_checks)} checks failed.")
    print("=" * 60)

    for check_name, failures, status in failed_checks:
        print(f"\nFAILED CHECK: {check_name}")
        print(f"Number of failures: {failures}")

        detail_query = failure_details[check_name]

        if detail_query is not None:
            print("Problematic records (maximum 20):")

            df_failed = spark.sql(detail_query)

            display(df_failed.limit(20))

        else:
            print("Table is empty. No records available for inspection.")

    raise Exception(
        f"Silver Data Quality failed: {len(failed_checks)} checks."
    )

else:
    print("All Silver Data Quality checks passed!")