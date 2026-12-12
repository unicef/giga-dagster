from io import BytesIO
from pathlib import Path

import numpy as np
import pandas as pd
from dagster_pyspark import PySparkResource
from pyspark import sql
from pyspark.sql import (
    SparkSession,
    functions as f,
)
from pyspark.sql.functions import concat_ws, sha2
from pyspark.sql.types import NullType
from src.constants import constants
from src.resources import ResourceKey
from src.spark.transform_functions import (
    add_admin_columns,
    add_missing_columns,
    create_health_id_giga,
)
from src.utils.adls import ADLSFileClient
from src.utils.metadata import get_output_metadata, get_table_preview
from src.utils.op_config import FileConfig
from src.utils.pandas import pandas_loader
from src.utils.schema import (
    get_schema_columns,
)
from src.utils.sentry import capture_op_exceptions

from dagster import (
    Failure,
    OpExecutionContext,
    Output,
    asset,
)


@asset(io_manager_key=ResourceKey.ADLS_PASSTHROUGH_IO_MANAGER.value)
@capture_op_exceptions
def adhoc__load_health_master_csv(
    context: OpExecutionContext,
    adls_file_client: ADLSFileClient,
    config: FileConfig,
) -> Output[bytes]:
    raw = adls_file_client.download_raw(config.filepath)
    return Output(raw, metadata=get_output_metadata(config))


@asset(io_manager_key=ResourceKey.ADLS_PANDAS_IO_MANAGER.value)
@capture_op_exceptions
def adhoc__health_master_data_transforms(
    context: OpExecutionContext,
    adhoc__load_health_master_csv: bytes,
    spark: PySparkResource,
    adls_file_client: ADLSFileClient,
    config: FileConfig,
) -> Output[pd.DataFrame]:
    s: SparkSession = spark.spark_session

    schema_columns = get_schema_columns(s, config.metastore_schema)
    with BytesIO(adhoc__load_health_master_csv) as buffer:
        df = pandas_loader(buffer, config.filepath, context=context)
        df = df.fillna(np.nan).replace([np.nan], [None])

    context.log.info(f"columns: {df.columns.tolist()}")
    context.log.info(f"row count: {len(df)}")

    if df.empty:
        raise Failure(
            f"Uploaded file {config.filepath} was read as an empty dataframe "
            "(0 data rows). Aborting run to avoid wiping the existing gold table."
        )

    df = df[[column.name for column in schema_columns if column.name in df.columns]]
    for column, dtype in df.dtypes.items():
        if dtype == "object":
            df[column] = df[column].astype("string")

    sdf = s.createDataFrame(df)

    sdf = add_missing_columns(sdf, schema_columns)
    sdf = create_health_id_giga(sdf)

    sdf = add_admin_columns(
        df=sdf,
        country_code_iso3=config.country_code,
        admin_level="admin1",
    )

    sdf = add_admin_columns(
        df=sdf,
        country_code_iso3=config.country_code,
        admin_level="admin2",
    )
    sdf = sdf.withColumn("signature", sha2(concat_ws("|", *sorted(sdf.columns)), 256))

    df = sdf.toPandas()
    df = df.drop_duplicates("health_id_giga")

    path = Path(config.filepath)
    stem = path.stem
    df_failed = df[df["health_id_giga"].isna()]
    output_filepath = (
        f"{constants.gold_folder}/dq-results/health-master/failed/{stem}.csv"
    )
    adls_file_client.upload_pandas_dataframe_as_file(
        context=context,
        data=df_failed,
        filepath=str(output_filepath),
    )

    context.log.info(f"columns: {df.columns.tolist()}")
    context.log.info(f"row count: {len(df)}")

    if df.empty:
        raise Failure(
            f"All rows from {config.filepath} were dropped during transforms. "
            "Aborting run to avoid wiping the existing gold table."
        )

    return Output(
        df, metadata={**get_output_metadata(config), "preview": get_table_preview(df)}
    )


@asset(io_manager_key=ResourceKey.ADLS_DELTA_IO_MANAGER.value)
@capture_op_exceptions
def adhoc__publish_health_master_to_gold(
    context: OpExecutionContext,
    spark: PySparkResource,
    config: FileConfig,
    adhoc__health_master_data_transforms: sql.DataFrame,
) -> Output[sql.DataFrame]:
    df = adhoc__health_master_data_transforms

    if df.isEmpty():
        raise Failure(
            "Incoming health master dataframe is empty. Refusing to publish: "
            "merging an empty dataset would delete all existing rows in gold."
        )

    context.log.info("original schema")
    context.log.info(df.schema.simpleString())

    void_columns = [
        field.name for field in df.schema.fields if isinstance(field.dataType, NullType)
    ]

    for col in void_columns:
        context.log.info(f"{col}")
        df = df.withColumn(col, f.col(col).cast("string"))

    context.log.info("updated schema")
    context.log.info(df.schema.simpleString())

    return Output(
        df,
        metadata={
            **get_output_metadata(config),
            "preview": get_table_preview(df),
        },
    )
