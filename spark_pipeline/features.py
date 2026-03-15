"""Feature preparation for offline fraud model training."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_transactions(spark, path: str) -> DataFrame:
    """Read PaySim CSV into a Spark DataFrame."""
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )


def build_training_frame(df: DataFrame) -> DataFrame:
    """Normalize columns and create offline training features."""
    prepared = (
        df.withColumn("event_time", F.col("step").cast("double"))
        .withColumn("transaction_type", F.upper(F.col("type")))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("source_balance_before", F.col("oldbalanceOrg").cast("double"))
        .withColumn("source_balance_after", F.col("newbalanceOrig").cast("double"))
        .withColumn("dest_balance_before", F.col("oldbalanceDest").cast("double"))
        .withColumn("dest_balance_after", F.col("newbalanceDest").cast("double"))
        .withColumn("label", F.col("isFraud").cast("double"))
        .withColumn("is_flagged_fraud", F.col("isFlaggedFraud").cast("double"))
        .withColumn(
            "source_balance_delta",
            F.col("source_balance_before") - F.col("source_balance_after"),
        )
        .withColumn(
            "dest_balance_delta",
            F.col("dest_balance_after") - F.col("dest_balance_before"),
        )
        .withColumn(
            "amount_to_source_balance_ratio",
            F.when(F.col("source_balance_before") > 0, F.col("amount") / F.col("source_balance_before")).otherwise(F.lit(1.0)),
        )
        .withColumn(
            "amount_to_dest_balance_ratio",
            F.when(F.col("dest_balance_before") > 0, F.col("amount") / F.col("dest_balance_before")).otherwise(F.lit(1.0)),
        )
        .withColumn(
            "source_drained_flag",
            F.when(F.col("source_balance_after") <= 0, F.lit(1.0)).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "is_transfer_or_cashout",
            F.when(
                F.col("transaction_type").isin("TRANSFER", "CASH_OUT"),
                F.lit(1.0),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "balance_mismatch_flag",
            F.when(
                F.abs(F.col("source_balance_delta") - F.col("amount")) > F.lit(1e-6),
                F.lit(1.0),
            ).otherwise(F.lit(0.0)),
        )
    )

    selected_columns = [
        "event_time",
        "transaction_type",
        "amount",
        "source_balance_before",
        "source_balance_after",
        "dest_balance_before",
        "dest_balance_after",
        "is_flagged_fraud",
        "source_balance_delta",
        "dest_balance_delta",
        "amount_to_source_balance_ratio",
        "amount_to_dest_balance_ratio",
        "source_drained_flag",
        "is_transfer_or_cashout",
        "balance_mismatch_flag",
        "label",
    ]
    return prepared.select(*selected_columns).na.fill(0.0)


def time_based_split(
    df: DataFrame, train_ratio: float = 0.7, val_ratio: float = 0.15
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Split by event_time so later steps are reserved for validation/test."""
    train_cutoff, val_cutoff = df.approxQuantile(
        "event_time", [train_ratio, train_ratio + val_ratio], 0.01
    )
    train_df = df.filter(F.col("event_time") <= F.lit(train_cutoff))
    val_df = df.filter(
        (F.col("event_time") > F.lit(train_cutoff))
        & (F.col("event_time") <= F.lit(val_cutoff))
    )
    test_df = df.filter(F.col("event_time") > F.lit(val_cutoff))
    return train_df, val_df, test_df
