"""
Aurora Outfitters — Incremental SCD Type 2 Customer Dimension & Orders Fact Load (PySpark).
Implements Rules 1–12 across Waves 1–3 and computes Questions Q1–Q16.
Run locally (Python 3.10+ & Java 17+) or in Google Colab (`!pip install pyspark`).
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

MIN_TS = "1900-01-01 00:00:00"
MAX_TS = "9999-12-31 00:00:00"

DIM_SCHEMA = StructType(
    [
        StructField("customer_sk", LongType(), False),
        StructField("customer_id", StringType(), False),
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("email", StringType(), False),
        StructField("city", StringType(), False),
        StructField("province", StringType(), False),
        StructField("loyalty_tier", StringType(), False),
        StructField("effective_from", StringType(), False),
        StructField("effective_to", StringType(), False),
        StructField("is_current", BooleanType(), False),
        StructField("is_inferred", BooleanType(), False),
    ]
)

FACT_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_date", StringType(), False),
        StructField("amount", DecimalType(12, 2), False),
        StructField("status", StringType(), False),
        StructField("modified_at", StringType(), False),
    ]
)


def is_blank(col_name: str) -> F.Column:
    return F.col(col_name).isNull() | (F.trim(F.col(col_name)) == "")


def dedup_latest(df: DataFrame, key_col: str) -> DataFrame:
    """Rule 3: Drop exact duplicate rows, then keep only the latest modified_at per key."""
    df_exact = df.dropDuplicates()
    win = Window.partitionBy(key_col).orderBy(F.col("modified_at").desc())
    return (
        df_exact.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def init_dim_customer(spark: SparkSession) -> DataFrame:
    """Rule 1: Unknown member row (-1) before wave 1."""
    return spark.createDataFrame(
        [
            (
                -1,
                "-1",
                "Unknown",
                "Unknown",
                "Unknown",
                "Unknown",
                "Unknown",
                "Unknown",
                MIN_TS,
                MAX_TS,
                True,
                False,
            )
        ],
        schema=DIM_SCHEMA,
    )


def process_customers(dim_df: DataFrame, incoming_custs: DataFrame) -> DataFrame:
    """Apply Rules 4, 5, 6, 7, and 10 (inferred backfill) to dim_customer."""
    if incoming_custs.rdd.isEmpty():
        return dim_df

    # Rule 4: Normalize missing city, province, loyalty_tier before comparison
    inc = (
        incoming_custs.withColumn(
            "city", F.when(is_blank("city"), F.lit("Unknown")).otherwise(F.col("city"))
        )
        .withColumn(
            "province",
            F.when(is_blank("province"), F.lit("Unknown")).otherwise(F.col("province")),
        )
        .withColumn(
            "loyalty_tier",
            F.when(is_blank("loyalty_tier"), F.lit("Bronze")).otherwise(
                F.col("loyalty_tier")
            ),
        )
    )

    max_sk = dim_df.agg(F.coalesce(F.max("customer_sk"), F.lit(0))).collect()[0][0]
    next_sk_base = max(1, int(max_sk) + 1)

    current_dim = dim_df.filter(F.col("is_current"))
    joined = inc.alias("i").join(
        current_dim.alias("d"), on="customer_id", how="left"
    )

    # Case A: Brand-new customers (Rule 5)
    new_custs_src = joined.filter(F.col("d.customer_sk").isNull())
    sk_win = Window.orderBy("customer_id")
    new_rows = new_custs_src.select(
        (F.row_number().over(sk_win) + F.lit(next_sk_base - 1))
        .cast(LongType())
        .alias("customer_sk"),
        F.col("i.customer_id"),
        F.col("i.first_name"),
        F.col("i.last_name"),
        F.col("i.email"),
        F.col("i.city"),
        F.col("i.province"),
        F.col("i.loyalty_tier"),
        F.lit(MIN_TS).alias("effective_from"),
        F.lit(MAX_TS).alias("effective_to"),
        F.lit(True).alias("is_current"),
        F.lit(False).alias("is_inferred"),
    )
    new_count = new_rows.count()
    next_sk_base += new_count

    # Case B: Existing inferred customers arriving with real data (Rule 10)
    inferred_updates = joined.filter(
        F.col("d.customer_sk").isNotNull() & (F.col("d.is_inferred") == True)
    ).select(
        F.col("i.customer_id"),
        F.col("i.first_name").alias("inf_first_name"),
        F.col("i.last_name").alias("inf_last_name"),
        F.col("i.email").alias("inf_email"),
        F.col("i.city").alias("inf_city"),
        F.col("i.province").alias("inf_province"),
        F.col("i.loyalty_tier").alias("inf_loyalty_tier"),
    )

    # Case C: Non-inferred existing customers (Rules 6 and 7)
    existing_non_inf = joined.filter(
        F.col("d.customer_sk").isNotNull() & (F.col("d.is_inferred") == False)
    )
    type1_updates = existing_non_inf.select(
        F.col("i.customer_id"),
        F.col("i.first_name").alias("t1_first_name"),
        F.col("i.last_name").alias("t1_last_name"),
        F.col("i.email").alias("t1_email"),
    )

    type2_changed = existing_non_inf.filter(
        (F.col("i.city") != F.col("d.city"))
        | (F.col("i.province") != F.col("d.province"))
        | (F.col("i.loyalty_tier") != F.col("d.loyalty_tier"))
    )
    expired_lookup = type2_changed.select(
        F.col("i.customer_id"), F.col("i.modified_at").alias("close_ts")
    )
    new_t2_versions = type2_changed.select(
        (F.row_number().over(sk_win) + F.lit(next_sk_base - 1))
        .cast(LongType())
        .alias("customer_sk"),
        F.col("i.customer_id"),
        F.col("i.first_name"),
        F.col("i.last_name"),
        F.col("i.email"),
        F.col("i.city"),
        F.col("i.province"),
        F.col("i.loyalty_tier"),
        F.col("i.modified_at").alias("effective_from"),
        F.lit(MAX_TS).alias("effective_to"),
        F.lit(True).alias("is_current"),
        F.lit(False).alias("is_inferred"),
    )

    # Update existing dim_customer rows in place for Rule 10 (inferred), Rule 7 (Type 1), and Rule 6 (expire old)
    updated_existing = (
        dim_df.alias("d")
        .join(inferred_updates.alias("inf"), on="customer_id", how="left")
        .join(type1_updates.alias("t1"), on="customer_id", how="left")
        .join(expired_lookup.alias("exp"), on="customer_id", how="left")
        .select(
            F.col("d.customer_sk"),
            F.col("d.customer_id"),
            F.coalesce(F.col("inf_first_name"), F.col("t1_first_name"), F.col("d.first_name")).alias("first_name"),
            F.coalesce(F.col("inf_last_name"), F.col("t1_last_name"), F.col("d.last_name")).alias("last_name"),
            F.coalesce(F.col("inf_email"), F.col("t1_email"), F.col("d.email")).alias("email"),
            F.coalesce(F.col("inf_city"), F.col("d.city")).alias("city"),
            F.coalesce(F.col("inf_province"), F.col("d.province")).alias("province"),
            F.coalesce(F.col("inf_loyalty_tier"), F.col("d.loyalty_tier")).alias("loyalty_tier"),
            F.col("d.effective_from"),
            F.when(
                (F.col("d.is_current") == True) & F.col("close_ts").isNotNull(),
                F.col("close_ts"),
            )
            .otherwise(F.col("d.effective_to"))
            .alias("effective_to"),
            F.when(
                (F.col("d.is_current") == True) & F.col("close_ts").isNotNull(),
                F.lit(False),
            )
            .otherwise(F.col("d.is_current"))
            .alias("is_current"),
            F.when(F.col("inf_first_name").isNotNull(), F.lit(False))
            .otherwise(F.col("d.is_inferred"))
            .alias("is_inferred"),
        )
    )

    return updated_existing.unionByName(new_rows).unionByName(new_t2_versions)


def process_orders(
    dim_df: DataFrame, fact_df: DataFrame, incoming_orders: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Apply Rules 8, 9, 10 (inferred insert), and 11 to dim_customer and fact_orders."""
    if incoming_orders.rdd.isEmpty():
        return dim_df, fact_df

    # Rule 9: blank customer_id -> "-1"
    orders_norm = incoming_orders.withColumn(
        "customer_id",
        F.when(is_blank("customer_id"), F.lit("-1")).otherwise(F.col("customer_id")),
    ).select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("order_date"),
        F.col("amount").cast(DecimalType(12, 2)).alias("amount"),
        F.col("status"),
        F.col("modified_at"),
    )

    # Rule 10: insert inferred members for any customer_id missing from dim_customer
    known_cids = dim_df.select("customer_id").distinct()
    missing_cids = (
        orders_norm.select("customer_id")
        .distinct()
        .join(known_cids, on="customer_id", how="left_anti")
    )
    if not missing_cids.rdd.isEmpty():
        max_sk = dim_df.agg(F.coalesce(F.max("customer_sk"), F.lit(0))).collect()[0][0]
        sk_win = Window.orderBy("customer_id")
        inferred_rows = missing_cids.select(
            (F.row_number().over(sk_win) + F.lit(max(1, int(max_sk) + 1) - 1))
            .cast(LongType())
            .alias("customer_sk"),
            F.col("customer_id"),
            F.lit("Unknown").alias("first_name"),
            F.lit("Unknown").alias("last_name"),
            F.lit("Unknown").alias("email"),
            F.lit("Unknown").alias("city"),
            F.lit("Unknown").alias("province"),
            F.lit("Unknown").alias("loyalty_tier"),
            F.lit(MIN_TS).alias("effective_from"),
            F.lit(MAX_TS).alias("effective_to"),
            F.lit(True).alias("is_current"),
            F.lit(True).alias("is_inferred"),
        )
        dim_df = dim_df.unionByName(inferred_rows)

    # Rule 11: one row per order_id; newer row overwrites existing
    combined_orders = fact_df.unionByName(orders_norm)
    win = Window.partitionBy("order_id").orderBy(F.col("modified_at").desc())
    updated_fact = (
        combined_orders.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return dim_df, updated_fact


def run_pipeline(data_dir: str = "late_arriving_puzzle/data") -> None:
    spark = SparkSession.builder.appName("AuroraOutfittersSCD2").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    base = Path(data_dir)
    dim_df = init_dim_customer(spark)
    fact_df = spark.createDataFrame([], schema=FACT_SCHEMA)

    cust_watermark = None
    order_watermark = None
    rejected_total = 0
    checkpoints = {}

    for wave in (1, 2, 3):
        raw_custs = spark.read.option("header", True).csv(str(base / f"wave{wave}_customers.csv"))
        raw_orders = spark.read.option("header", True).csv(str(base / f"wave{wave}_orders.csv"))

        # Rule 2: Compute highest modified_at seen in source (including rows later rejected)
        wave_c_max = raw_custs.agg(F.max("modified_at")).collect()[0][0]
        wave_o_max = raw_orders.agg(F.max("modified_at")).collect()[0][0]

        if wave >= 2:
            custs_inc = raw_custs.filter(F.col("modified_at") > F.lit(cust_watermark))
            orders_inc = raw_orders.filter(F.col("modified_at") > F.lit(order_watermark))
        else:
            custs_inc = raw_custs
            orders_inc = raw_orders

        cust_watermark = max(cust_watermark, wave_c_max) if cust_watermark else wave_c_max
        order_watermark = max(order_watermark, wave_o_max) if order_watermark else wave_o_max

        # Rule 3: Deduplicate
        custs_dedup = dedup_latest(custs_inc, "customer_id")
        orders_dedup = dedup_latest(orders_inc, "order_id")

        # Rule 8: Count and drop orders with blank amount
        rejected_total += orders_dedup.filter(is_blank("amount")).count()
        valid_orders = orders_dedup.filter(~is_blank("amount"))

        # Load customers before orders, persisting checkpoint cleanly
        dim_df = process_customers(dim_df, custs_dedup).localCheckpoint()
        dim_df, fact_df = process_orders(dim_df, fact_df, valid_orders)
        dim_df = dim_df.localCheckpoint()
        fact_df = fact_df.localCheckpoint()

        checkpoints[wave] = (dim_df.count(), fact_df.count())

    # Rule 12: Point-in-time join on final tables for Q13 and Q14
    pit = fact_df.alias("f").join(
        dim_df.alias("d"),
        (F.col("f.customer_id") == F.col("d.customer_id"))
        & (F.col("d.effective_from") <= F.concat(F.col("f.order_date"), F.lit(" 00:00:00")))
        & (F.concat(F.col("f.order_date"), F.lit(" 00:00:00")) < F.col("d.effective_to")),
        how="inner",
    )

    cust_versions = (
        dim_df.filter(F.col("customer_id") != "-1")
        .groupBy("customer_id")
        .count()
    )

    q1, q2 = checkpoints[1]
    q3, q4 = checkpoints[2]
    q5, q10 = checkpoints[3]
    q6 = dim_df.filter(F.col("is_current")).count()
    q7 = cust_versions.filter(F.col("count") > 1).count()
    q8 = cust_versions.filter(F.col("count") == 3).count()
    q9 = dim_df.filter(F.col("is_inferred")).count()
    q11 = fact_df.agg(F.sum("amount")).collect()[0][0]
    q12 = fact_df.filter(F.col("status") == "Cancelled").count()
    q13 = pit.filter(F.col("d.loyalty_tier") == "Gold").agg(F.sum("f.amount")).collect()[0][0]
    q14 = pit.filter(F.col("d.customer_id") == "-1").count()
    q15 = rejected_total
    q16 = order_watermark

    print(f"Q1={q1}, Q2={q2}, Q3={q3}, Q4={q4}")
    print(f"Q5={q5}, Q6={q6}, Q7={q7}, Q8={q8}, Q9={q9}")
    print(f"Q10={q10}, Q11={q11:.2f}, Q12={q12}, Q13={q13:.2f}, Q14={q14}, Q15={q15}, Q16={q16}")
    spark.stop()


if __name__ == "__main__":
    run_pipeline()
