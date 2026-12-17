# Databricks notebook source
gold_checks = [
    # GOLD: Dostave po danu
    {
        "name": "Daily table not empty",
        "query": """
            SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS failures
            FROM workspace.gold.dostave_po_danu
        """
    },

    {
        "name": "Valid date",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_danu
            WHERE datum IS NULL
        """
    },

    {
        "name": "Unique date",
        "query": """
            SELECT COALESCE(SUM(cnt - 1), 0) AS failures
            FROM (
                SELECT COUNT(*) AS cnt
                FROM workspace.gold.dostave_po_danu
                GROUP BY datum
                HAVING COUNT(*) > 1
            )
        """
    },

    {
        "name": "Valid daily delivery count",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_danu
            WHERE broj_dostava IS NULL
                OR broj_dostava <= 0
        """
    },

    {
        "name": "Valid daily order value",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_danu
            WHERE `vrednost_porudžbine` IS NULL
        """
    },

    {
        "name": "Daily count reconciliation with Silver",
        "query": """
            WITH silver_daily AS (
                SELECT
                    TO_DATE(pickup_datetime) AS datum,
                    COUNT(*) AS silver_count
                FROM workspace.silver.dostave
                GROUP BY TO_DATE(pickup_datetime)
            ),

            gold_daily AS (
                SELECT
                    datum,
                    broj_dostava AS gold_count
                FROM workspace.gold.dostave_po_danu
            )

            SELECT COUNT(*) AS failures
            FROM silver_daily s
            FULL OUTER JOIN gold_daily g
                ON s.datum <=> g.datum
            WHERE COALESCE(s.silver_count, 0)
                <> COALESCE(g.gold_count, 0)
        """
    },


    # GOLD: Dostave po regionu i kurirskoj službi

    {
        "name": "Region table not empty",
        "query": """
            SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS failures
            FROM workspace.gold.dostave_po_regionu
        """
    },

    {
        "name": "Valid region and courier",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_regionu
            WHERE region IS NULL
                OR sluzba IS NULL
        """
    },

    {
        "name": "Unique region-courier combination",
        "query": """
            SELECT COALESCE(SUM(cnt - 1), 0) AS failures
            FROM (
                SELECT COUNT(*) AS cnt
                FROM workspace.gold.dostave_po_regionu
                GROUP BY region, sluzba
                HAVING COUNT(*) > 1
            )
        """
    },

    {
        "name": "Valid regional delivery count",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_regionu
            WHERE broj_dostava IS NULL
                OR broj_dostava <= 0
        """
    },

    {
        "name": "Valid average delivery duration",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_regionu
            WHERE prosecno_trajanje_min IS NULL
                OR prosecno_trajanje_min <= 0
        """
    },

    {
        "name": "Valid late delivery percentage",
        "query": """
            SELECT COUNT(*) AS failures
            FROM workspace.gold.dostave_po_regionu
            WHERE procenat_zakasnelih_dostava IS NULL
                OR procenat_zakasnelih_dostava < 0
                OR procenat_zakasnelih_dostava > 100
        """
    },
    
    {
    "name": "Regional count reconciliation with Silver",
    "query": """
        SELECT
            CASE
                WHEN
                    (SELECT COUNT(*)
                     FROM workspace.silver.dostave)
                    =
                    (SELECT COALESCE(SUM(broj_dostava), 0)
                     FROM workspace.gold.dostave_po_regionu)
                THEN 0
                ELSE 1
            END AS failures
    """
}
]

# COMMAND ----------

gold_failure_details = {
    "Daily table not empty": None,

    "Valid date": """
        SELECT *
        FROM workspace.gold.dostave_po_danu
        WHERE datum IS NULL
    """,

    "Unique date": """
        WITH duplicates AS (
            SELECT datum
            FROM workspace.gold.dostave_po_danu
            GROUP BY datum
            HAVING COUNT(*) > 1
        )

        SELECT g.*
        FROM workspace.gold.dostave_po_danu g
        JOIN duplicates d
            ON g.datum <=> d.datum
    """,

    "Valid daily delivery count": """
        SELECT *
        FROM workspace.gold.dostave_po_danu
        WHERE broj_dostava IS NULL
            OR broj_dostava <= 0
    """,

    "Valid daily order value": """
        SELECT *
        FROM workspace.gold.dostave_po_danu
        WHERE `vrednost_porudžbine` IS NULL
    """,

    "Daily count reconciliation with Silver": """
        WITH silver_daily AS (
            SELECT TO_DATE(pickup_datetime) AS datum,
                   COUNT(*) AS silver_count
            FROM workspace.silver.dostave
            GROUP BY TO_DATE(pickup_datetime)
        ),

        gold_daily AS (
            SELECT datum, broj_dostava AS gold_count
            FROM workspace.gold.dostave_po_danu
        )

        SELECT
            s.datum,
            s.silver_count,
            g.gold_count,
            COALESCE(s.silver_count, 0)
                - COALESCE(g.gold_count, 0) AS razlika
        FROM silver_daily s
        FULL OUTER JOIN gold_daily g
            ON s.datum <=> g.datum
        WHERE COALESCE(s.silver_count, 0)
            <> COALESCE(g.gold_count, 0)
    """,

    "Region table not empty": None,

    "Valid region and courier": """
        SELECT *
        FROM workspace.gold.dostave_po_regionu
        WHERE region IS NULL OR sluzba IS NULL
    """,

    "Unique region-courier combination": """
        WITH duplicates AS (
            SELECT region, sluzba
            FROM workspace.gold.dostave_po_regionu
            GROUP BY region, sluzba
            HAVING COUNT(*) > 1
        )

        SELECT g.*
        FROM workspace.gold.dostave_po_regionu g
        JOIN duplicates d
            ON g.region <=> d.region
            AND g.sluzba <=> d.sluzba
    """,

    "Valid regional delivery count": """
        SELECT *
        FROM workspace.gold.dostave_po_regionu
        WHERE broj_dostava IS NULL OR broj_dostava <= 0
    """,

    "Valid average delivery duration": """
        SELECT *
        FROM workspace.gold.dostave_po_regionu
        WHERE prosecno_trajanje_min IS NULL
            OR prosecno_trajanje_min <= 0
    """,

    "Valid late delivery percentage": """
        SELECT *
        FROM workspace.gold.dostave_po_regionu
        WHERE procenat_zakasnelih_dostava IS NULL
            OR procenat_zakasnelih_dostava < 0
            OR procenat_zakasnelih_dostava > 100
    """,

    "Regional count reconciliation with Silver": """
    SELECT
        (SELECT COUNT(*)
         FROM workspace.silver.dostave) AS silver_count,

        (SELECT COALESCE(SUM(broj_dostava), 0)
         FROM workspace.gold.dostave_po_regionu) AS gold_count
    """
}

# COMMAND ----------

gold_results = []

for check in gold_checks:
    failures = spark.sql(
        check["query"]
    ).first()["failures"]

    status = "PASS" if failures == 0 else "FAIL"

    gold_results.append((
        check["name"],
        failures,
        status
    ))

# COMMAND ----------

df_gold_dq_report = spark.createDataFrame(
    gold_results,
    ["check_name", "failed_records", "status"]
)

display(df_gold_dq_report)

# COMMAND ----------

failed_checks = [
    row for row in gold_results
    if row[1] > 0
]

if failed_checks:
    print(f"Gold Data Quality FAILED: {len(failed_checks)} checks failed.")
    print("=" * 60)

    for check_name, failures, status in failed_checks:
        print(f"\nFAILED CHECK: {check_name}")
        print(f"Number of failures: {failures}")

        detail_query = gold_failure_details[check_name]

        if detail_query is not None:
            display(
                spark.sql(detail_query).limit(20)
            )

        else:
            print("Table is empty. No records available.")

    raise Exception(
        f"Gold Data Quality failed: {len(failed_checks)} checks."
    )

else:
    print("All Gold Data Quality checks passed!")