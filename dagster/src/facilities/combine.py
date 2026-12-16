"""Join a facility core table to its member table without ambiguous columns.

A column such as ``country_code`` or ``facility_id_giga`` can be stored on both
tables. Spark keeps both copies after a join, and a later unqualified reference
fails. This join keeps one column per name.
"""

from pyspark.sql import (
    DataFrame,
    functions as f,
)

from src.facilities.specs import FACILITY_ID_COLUMN


def combine_facility_tables(core: DataFrame, extension: DataFrame) -> DataFrame:
    """Left-join ``extension`` onto ``core`` by ``facility_id_giga``.

    Columns that exist on both sides become one column. The member value is
    used when it is present; otherwise the core value is kept. Columns that
    exist on only one side are kept as they are.
    """
    if FACILITY_ID_COLUMN not in extension.columns:
        return core

    shared = [
        column
        for column in extension.columns
        if column in core.columns and column != FACILITY_ID_COLUMN
    ]
    member = extension
    for column in shared:
        member = member.withColumnRenamed(column, f"__member_{column}")

    combined = core.join(member, on=FACILITY_ID_COLUMN, how="left")
    for column in shared:
        member_column = f"__member_{column}"
        combined = combined.withColumn(
            column,
            f.coalesce(f.col(member_column), f.col(column)),
        ).drop(member_column)
    return combined
