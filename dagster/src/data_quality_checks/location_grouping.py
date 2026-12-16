"""Location-grouping primitives shared by the DQ checks and the silver merge.

Each function takes an optional ``reference`` frame of rows that participate in
the grouping but never appear in the output. ``None`` restores file-scoped
behaviour, which is what master wants since its input is already the full dataset.
"""

import hashlib

import networkx as nx
import pandas as pd
from networkx.algorithms.clique import find_cliques as maximal_cliques
from pyspark import sql
from pyspark.sql import functions as f
from pyspark.sql.types import StructType

from src.utils.logger import get_context_with_fallback_logger
from src.utils.nocodb.get_nocodb_data import (
    get_nocodb_table_as_pandas_dataframe,
    get_nocodb_table_id_from_name,
)

# Spark equi-joins drop null keys, whereas Window.partitionBy groups them
# together; the sentinel keeps the union-based grouping equivalent.
_NULL_SENTINEL = "\u0002"
_KEY_SEPARATOR = "\u0001"

GROUP_KEY_COLUMN = "_group_key"
GROUP_COUNT_COLUMN = "_group_count"

# Non-key value columns of a duplicate-group-member frame, in report column order.
DUPLICATE_REPORT_DISPLAY_COLUMNS = [
    "facility_name",
    "facility_level_govt",
    "geo_latitude",
    "geo_longitude",
    "admin1",
    "admin2",
]

# Shared identity columns for every duplicate-group-member frame in the duplicates
# report; each check type appends its own group id/count columns to this prefix.
MEMBER_IDENTITY_SCHEMA = (
    "facility_id_govt string, facility_name string, facility_level_govt string, "
    "geo_latitude double, geo_longitude double, admin1 string, admin2 string, source string, "
    "row_num int"
)

# Master is always a single row/source per facility_id_govt — no need to
# disambiguate, unlike file rows which may have physical dupes.
MASTER_ROW_NUM = 1

_REPORT_COLUMN_TYPES = {
    "geo_latitude": "double",
    "geo_longitude": "double",
}


def report_column(frame: sql.DataFrame, column: str) -> sql.Column:
    """A report column, or null when this facility type does not have it.

    School rows carry ``facility_level_govt``. A health-facility upload does
    not. The duplicate report still has one schema for every facility type.
    """
    if column in frame.columns:
        return f.col(column)
    spark_type = _REPORT_COLUMN_TYPES.get(column, "string")
    return f.lit(None).cast(spark_type)


LOCATION_MEMBERS_SCHEMA = (
    f"{MEMBER_IDENTITY_SCHEMA}, duplicate_location_rows_id string, "
    "duplicate_location_rows_count int"
)


def null_coordinates(df: sql.DataFrame) -> sql.Column:
    return (
        f.col("geo_latitude").isNull()
        | f.isnan(f.col("geo_latitude"))
        | f.col("geo_longitude").isNull()
        | f.isnan(f.col("geo_longitude"))
    )


def hash_id_column(source: sql.Column) -> sql.Column:
    """First 8 hex chars of source's md5, forced to contain at least 2 letters so
    spreadsheets can't misread it as a plain number or scientific notation (e.g. "97203e73").
    """
    digest = f.md5(source)
    candidate = f.substring(digest, 1, 8)
    letter_count = f.length(f.regexp_replace(candidate, "[^a-f]", ""))
    fallback_alphabet = f.array(*[f.lit(c) for c in "abcdef"])
    fallback_char = lambda pos: f.element_at(  # noqa: E731
        fallback_alphabet,
        (f.conv(f.substring(digest, pos, 1), 16, 10).cast("int") % 6) + 1,
    )
    return f.when(
        letter_count < 2,
        f.concat(fallback_char(9), fallback_char(10), f.substring(candidate, 3, 6)),
    ).otherwise(candidate)


def hash_id_str(digest_hex: str) -> str:
    """Python-side counterpart to ``hash_id_column`` for a precomputed md5 hexdigest.
    Used by callers (like ``assign_proximity_groups``) that already have a hashlib digest.
    """
    candidate = digest_hex[:8]
    if sum(c in "abcdef" for c in candidate) >= 2:
        return candidate
    fallback_1 = "abcdef"[int(digest_hex[8], 16) % 6]
    fallback_2 = "abcdef"[int(digest_hex[9], 16) % 6]
    return fallback_1 + fallback_2 + candidate[2:]


def location_id_column() -> sql.Column:
    """Key identifying an exact coordinate pair.

    Shared so the DQ run and the post-merge refresh hash the same string, and
    ``dq_duplicate_location_rows_id`` stays stable between them.
    """
    return f.concat_ws(
        "_",
        f.col("geo_longitude").cast("string"),
        f.col("geo_latitude").cast("string"),
    )


def location_duplicate_columns(
    count_col: sql.Column, null_coords: sql.Column
) -> dict[str, sql.Column]:
    """The three exact-location duplicate expressions, keyed by dq_-prefixed column name.

    Shared by the DQ run and the post-merge refresh so the two cannot drift — the
    ID has to hash identically on both sides.

    ``_count`` and ``_id`` are null unless the row actually shares its coordinate
    with another row (``count_col > 1``), matching ``dq_duplicate_group_count_50m``/
    ``dq_duplicate_group_id_50m``'s null-when-not-grouped behaviour — a unique
    coordinate has no duplicate group to size or identify.
    """
    is_duplicate = ~null_coords & (count_col > 1)
    return {
        "dq_duplicate_location_rows_flag": f.when(null_coords, f.lit(None).cast("int"))
        .when(count_col > 1, 1)
        .otherwise(0),
        "dq_duplicate_location_rows_count": f.when(is_duplicate, count_col.cast("int")),
        "dq_duplicate_location_rows_id": f.when(
            is_duplicate, hash_id_column(location_id_column())
        ).otherwise(f.lit(None).cast("string")),
    }


def to_spark_safe(
    pdf: pd.DataFrame, int_columns: list[str], string_columns: list[str] = ()
) -> pd.DataFrame:
    """Convert nullable pandas dtypes to object columns Spark can infer from.

    dtype=object on assignment is required, not cosmetic: a plain list mixing
    ``int`` and ``None`` gets silently upcast back to float64 by pandas (turning
    2 into 2.0) the moment it's assigned into a column, which IntegerType()
    then rejects outright.
    """
    for column in int_columns:
        pdf[column] = pd.Series(
            [None if pd.isna(v) else int(v) for v in pdf[column]],
            index=pdf.index,
            dtype=object,
        )
    for column in string_columns:
        pdf[column] = pd.Series(
            [None if pd.isna(v) else str(v) for v in pdf[column]],
            index=pdf.index,
            dtype=object,
        )
    return pdf


def join_pandas_result_to_spark(
    df: sql.DataFrame,
    result_pdf: pd.DataFrame,
    result_columns: list[str],
    schema: StructType = None,
) -> sql.DataFrame:
    """Left-join a Pandas result onto ``df`` by facility_id_giga."""
    result_keyed = result_pdf[["facility_id_giga"] + result_columns].drop_duplicates(
        subset="facility_id_giga", keep="first"
    )
    result_sdf = df.sparkSession.createDataFrame(result_keyed, schema=schema)
    return df.join(result_sdf, on="facility_id_giga", how="left")


def group_key(columns: list[str]) -> sql.Column:
    return f.concat_ws(
        _KEY_SEPARATOR,
        *[
            f.coalesce(f.col(column).cast("string"), f.lit(_NULL_SENTINEL))
            for column in columns
        ],
    )


def build_reference_frame(
    silver: sql.DataFrame,
    upload: sql.DataFrame,
    columns: list[str],
    context=None,
) -> sql.DataFrame:
    """Silver rows that group alongside ``upload``.

    Silver rows whose ``facility_id_govt`` is in the upload are excluded — the upload
    carries their new version, so keeping both makes every updated school a
    duplicate of itself.
    """
    logger = get_context_with_fallback_logger(context)

    if silver is None or "facility_id_govt" not in silver.columns:
        return None

    if "geo_latitude" not in silver.columns or "geo_longitude" not in silver.columns:
        logger.info("No location reference frame — silver has no coordinates")
        return None

    upload_ids = upload.select("facility_id_govt").distinct()
    scoped = silver.where(~null_coordinates(silver)).join(
        upload_ids, on="facility_id_govt", how="left_anti"
    )
    return scoped.select(
        *[report_column(scoped, column).alias(column) for column in columns]
    )


def add_group_counts(
    df: sql.DataFrame,
    reference: sql.DataFrame,
    columns: list[str],
    count_column: str = None,
) -> sql.DataFrame:
    """Add ``_group_count``: rows sharing ``columns`` across ``df`` and ``reference``.

    ``count_column`` counts only rows where that column is non-null, matching
    ``count(col)`` rather than ``count(*)``.
    """
    df = df.withColumn(GROUP_KEY_COLUMN, group_key(columns))

    def keys_of(frame: sql.DataFrame) -> sql.DataFrame:
        if count_column is not None:
            frame = frame.where(f.col(count_column).isNotNull())
        return frame.select(group_key(columns).alias(GROUP_KEY_COLUMN))

    keys = df.select(GROUP_KEY_COLUMN) if count_column is None else keys_of(df)
    if reference is not None:
        keys = keys.unionByName(keys_of(reference))

    counts = keys.groupBy(GROUP_KEY_COLUMN).agg(
        f.count("*").cast("int").alias(GROUP_COUNT_COLUMN)
    )
    return (
        df.join(counts, on=GROUP_KEY_COLUMN, how="left")
        .withColumn(GROUP_COUNT_COLUMN, f.coalesce(f.col(GROUP_COUNT_COLUMN), f.lit(0)))
        .drop(GROUP_KEY_COLUMN)
    )


def materialize_location_duplicate_members(
    df: sql.DataFrame, reference: sql.DataFrame = None
) -> sql.DataFrame:
    """Every row (file or master) belonging to a flagged exact-location duplicate group.

    ``df`` must already carry ``dq_duplicate_location_rows_flag/_id/_count`` (i.e. this
    runs after ``duplicate_set_checks``).
    """
    if "dq_duplicate_location_rows_flag" not in df.columns:
        return df.sparkSession.createDataFrame([], LOCATION_MEMBERS_SCHEMA)

    flagged = df.filter(f.col("dq_duplicate_location_rows_flag") == 1).withColumn(
        "location_id", location_id_column()
    )
    file_members = flagged.select(
        report_column(flagged, "facility_id_govt").alias("facility_id_govt"),
        *[
            report_column(flagged, column).alias(column)
            for column in DUPLICATE_REPORT_DISPLAY_COLUMNS
        ],
        f.lit("file").alias("source"),
        f.col("dq_duplicate_location_rows_id").alias("duplicate_location_rows_id"),
        f.col("dq_duplicate_location_rows_count").alias(
            "duplicate_location_rows_count"
        ),
        "row_num",
    )

    if reference is None:
        return file_members

    # The group's count is shared by every member, so any flagged file row's count
    # broadcasts onto the master rows sharing its location_id.
    group_counts = flagged.select(
        "location_id", "dq_duplicate_location_rows_count"
    ).distinct()
    master_members = (
        reference.withColumn("location_id", location_id_column())
        .join(group_counts, on="location_id", how="inner")
        .select(
            report_column(reference, "facility_id_govt").alias("facility_id_govt"),
            *[
                report_column(reference, column).alias(column)
                for column in DUPLICATE_REPORT_DISPLAY_COLUMNS
            ],
            f.lit("master").alias("source"),
            hash_id_column(f.col("location_id")).alias("duplicate_location_rows_id"),
            f.col("dq_duplicate_location_rows_count").alias(
                "duplicate_location_rows_count"
            ),
            f.lit(MASTER_ROW_NUM).alias("row_num"),
        )
    )
    return file_members.unionByName(master_members)


def combine_duplicate_members(
    location_members: sql.DataFrame, fifty_m_members: sql.DataFrame
) -> sql.DataFrame:
    """One row per physical file/master row in either duplicate group.

    Joined on facility_id_govt + source + row_num, not facility_id_govt alone — a
    school with multiple physical duplicate rows in the file would otherwise fan
    out into a cross product between the two member frames.
    """
    join_key = ["facility_id_govt", "source", "row_num"]
    exact_location = location_members.select(
        *join_key,
        *[
            f.col(c).alias(f"_exact_location_{c}")
            for c in DUPLICATE_REPORT_DISPLAY_COLUMNS
        ],
        "duplicate_location_rows_id",
        "duplicate_location_rows_count",
    )
    fifty_m = fifty_m_members.select(
        *join_key,
        *[f.col(c).alias(f"_fifty_m_{c}") for c in DUPLICATE_REPORT_DISPLAY_COLUMNS],
        "duplicate_group_id_50m",
        "duplicate_group_count_50m",
    )
    return exact_location.join(fifty_m, on=join_key, how="full_outer").select(
        "facility_id_govt",
        "source",
        *[
            f.coalesce(f.col(f"_exact_location_{c}"), f.col(f"_fifty_m_{c}")).alias(c)
            for c in DUPLICATE_REPORT_DISPLAY_COLUMNS
        ],
        f.col("duplicate_location_rows_id")
        .isNotNull()
        .cast("int")
        .alias("duplicate_location_rows_flag"),
        "duplicate_location_rows_id",
        "duplicate_location_rows_count",
        f.col("duplicate_group_id_50m")
        .isNotNull()
        .cast("int")
        .alias("duplicate_group_flag_50m"),
        "duplicate_group_id_50m",
        "duplicate_group_count_50m",
    )


DUPLICATES_REPORT_FLAG_COLUMNS = [
    "duplicate_location_rows_flag",
    "duplicate_group_flag_50m",
]

# Structural report columns with no backing dq_ check, so NocoDB has no row for them.
_DUPLICATES_REPORT_STRUCTURAL_COLUMN_NAMES = {
    "source": "Source",
    "approval_status": "Approval Status",
}


def _human_readable_column_names(
    dq_config_table: str = "SchoolGeolocationMasterDQChecks",
) -> dict[str, str]:
    """dq_ check column (sans prefix) -> NocoDB "Human Readable Name"."""
    table_id = get_nocodb_table_id_from_name(table_name=dq_config_table)
    table = get_nocodb_table_as_pandas_dataframe(table_id=table_id)
    names = table.set_index("DQ Table Column Name")["Human Readable Name"].to_dict()
    return {
        col.replace("dq_", "", 1): name
        for col, name in names.items()
        if isinstance(col, str) and col.startswith("dq_")
    }


def finalize_duplicates_report(
    duplicates_report: sql.DataFrame,
    dq_config_table: str = "SchoolGeolocationMasterDQChecks",
) -> sql.DataFrame:
    """Render flag columns as Yes/No and rename generated columns to human-readable labels."""
    for column in DUPLICATES_REPORT_FLAG_COLUMNS:
        duplicates_report = duplicates_report.withColumn(
            column, f.when(f.col(column) == 1, "No").otherwise("Yes")
        )
    names = {
        **_DUPLICATES_REPORT_STRUCTURAL_COLUMN_NAMES,
        **_human_readable_column_names(dq_config_table),
    }
    for raw_name, human_name in names.items():
        if raw_name in duplicates_report.columns:
            duplicates_report = duplicates_report.withColumnRenamed(
                raw_name, human_name
            )
    return duplicates_report


def attach_approval_status(
    duplicates_report: sql.DataFrame,
    dq_results: sql.DataFrame,
    dq_id_column: str = "facility_id_govt",
) -> sql.DataFrame:
    """approval_status is only meaningful for "file" rows — master rows have no DQ
    run of their own for this upload, so they stay NULL."""
    relevant_ids = duplicates_report.select("facility_id_govt").distinct()
    approval_source = dq_results
    if dq_id_column != "facility_id_govt":
        approval_source = approval_source.withColumn(
            "facility_id_govt", f.col(dq_id_column)
        )
    approval = (
        approval_source.join(relevant_ids, on="facility_id_govt", how="inner")
        .select("facility_id_govt", "dq_has_critical_error")
        .dropDuplicates(["facility_id_govt"])
        .withColumn(
            "approval_status",
            f.when(f.col("dq_has_critical_error") == 1, "rejected").otherwise(
                "approved"
            ),
        )
        .drop("dq_has_critical_error")
    )
    return duplicates_report.join(approval, on="facility_id_govt", how="left")


def _partition_graph_by_max_cliques(graph: nx.Graph) -> list:
    """Partition a graph into maximal cliques for duplicate grouping."""

    def total_clique_weight(graph, clique):
        return sum(
            graph[u][v].get("weight", 1)
            for u in clique
            for v in clique
            if u < v and graph.has_edge(u, v)
        )

    remaining = graph.copy()
    cliques = []
    while len(remaining.nodes) > 0:
        all_cliques = list(maximal_cliques(remaining))
        max_size = max(len(c) for c in all_cliques)
        largest_cliques = [c for c in all_cliques if len(c) == max_size]
        chosen_clique = min(
            largest_cliques, key=lambda c: total_clique_weight(remaining, c)
        )
        cliques.append(chosen_clique)
        remaining.remove_nodes_from(chosen_clique)
    return cliques


def assign_proximity_groups(graph: nx.Graph) -> pd.DataFrame:
    """Resolve a proximity graph into flag / group id / neighbour count per node.

    Connected components are partitioned into maximal cliques so a chain of
    near-neighbours is not collapsed into one oversized group. The group id is an
    8-char md5 hash of its sorted members, matching dq_duplicate_location_rows_id's
    hash-based ID convention.
    """
    groups = []
    for component in nx.connected_components(graph):
        subgraph = graph.subgraph(component).copy()
        if len(subgraph) <= 1:
            continue
        groups.extend(
            sorted(clique)
            for clique in _partition_graph_by_max_cliques(subgraph)
            if len(clique) > 1
        )

    duplicate_map = {}
    for members in groups:
        digest_hex = hashlib.md5(
            ",".join(str(m) for m in members).encode(), usedforsecurity=False
        ).hexdigest()
        group_id = hash_id_str(digest_hex)
        for node in members:
            duplicate_map[node] = group_id

    nodes = list(graph.nodes())
    # +1 so count includes the row itself, matching dq_duplicate_location_rows_count. Only displayed when count > 1
    counts = [graph.degree(node) + 1 for node in nodes]
    return pd.DataFrame(
        {
            "facility_id_giga": nodes,
            "flag": [1 if node in duplicate_map else 0 for node in nodes],
            "group_id": [duplicate_map.get(node) for node in nodes],
            "count": [c if c > 1 else None for c in counts],
        }
    )
