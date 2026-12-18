from datetime import UTC, datetime
from io import BytesIO

import pandas as pd
from dagster_pyspark import PySparkResource
from delta.tables import DeltaTable
from icecream import ic
from models.file_upload import FileUpload
from pyspark import sql
from pyspark.sql import (
    SparkSession,
    functions as f,
)
from pyspark.sql.types import StringType, StructField, StructType
from sqlalchemy import select
from src.constants import DataTier
from src.data_quality_checks.utils import (
    build_dq_summary_statistics,
    dq_split_failed_rows,
    dq_split_passed_rows,
    row_level_checks,
)
from src.internal.common_assets.staging import StagingMode, StagingStep
from src.resources import ResourceKey
from src.schemas.file_upload import FileUploadConfig
from src.spark.config_expectations import config as config_expectations
from src.spark.coverage_transform_functions import (
    fb_coverage_merge,
    fb_transforms,
    itu_coverage_merge,
    itu_transforms,
)
from src.spark.transform_functions import (
    add_missing_columns,
    column_mapping_rename,
)
from src.utils.adls import ADLSFileClient
from src.utils.aggregate_value_maps_for_pdf import aggregate_value_maps_for_pdf
from src.utils.data_quality_descriptions import (
    convert_dq_checks_to_human_readeable_descriptions_and_upload,
)
from src.utils.datahub.emit_dataset_metadata import (
    datahub_emit_metadata_with_exception_catcher,
)
from src.utils.db.primary import get_db_context
from src.utils.delta import create_delta_table, create_schema
from src.utils.metadata import (
    get_output_metadata,
    get_staging_change_type_metadata,
    get_table_preview,
)
from src.utils.op_config import FileConfig
from src.utils.pandas import pandas_loader
from src.utils.schema import (
    construct_full_table_name,
    construct_schema_name_for_tier,
    get_schema_columns,
    get_schema_columns_datahub,
)
from src.utils.send_email_dq_report import send_email_dq_report_with_config
from src.utils.sentry import capture_op_exceptions

from dagster import OpExecutionContext, Output, asset


@asset(io_manager_key=ResourceKey.ADLS_PASSTHROUGH_IO_MANAGER.value)
@capture_op_exceptions
def coverage_raw(
    context: OpExecutionContext,
    adls_file_client: ADLSFileClient,
    config: FileConfig,
    spark: PySparkResource,
) -> bytes:
    df = adls_file_client.download_raw(config.filepath)

    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
    )
    yield Output(df, metadata=get_output_metadata(config))


@asset(io_manager_key=ResourceKey.ADLS_PANDAS_IO_MANAGER.value)
@capture_op_exceptions
def coverage_data_quality_results(
    context: OpExecutionContext,
    config: FileConfig,
    coverage_raw: bytes,
    spark: PySparkResource,
) -> Output[pd.DataFrame]:
    s: SparkSession = spark.spark_session

    with get_db_context() as db:
        file_upload = db.scalar(
            select(FileUpload).where(FileUpload.id == config.filename_components.id),
        )
        if file_upload is None:
            raise FileNotFoundError(
                f"Database entry for FileUpload with id `{config.filename_components.id}` was not found",
            )

        file_upload = FileUploadConfig.from_orm(file_upload)

    with BytesIO(coverage_raw) as buffer:
        buffer.seek(0)
        pdf = pandas_loader(buffer, config.filepath, context=context)

    source = config.filename_components.source
    schema_name = config.metastore_schema
    id = config.filename_components.id
    country_code = config.country_code
    dataset_type = f"coverage_{source}"
    current_timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")

    df_raw = s.createDataFrame(pdf)
    df, column_mapping = column_mapping_rename(
        df_raw,
        file_upload.column_to_schema_mapping,
    )
    columns = get_schema_columns(s, f"coverage_{source}")
    df = add_missing_columns(df, columns)
    geolocation_silver_table = construct_full_table_name(
        construct_schema_name_for_tier("school_geolocation", DataTier.SILVER),
        country_code,
    )
    geolocation_silver = None
    if s.catalog.tableExists(geolocation_silver_table):
        s.catalog.refreshTable(geolocation_silver_table)
        geolocation_silver = DeltaTable.forName(s, geolocation_silver_table).toDF()

    dq_results = row_level_checks(
        df=df,
        dataset_type=dataset_type,
        _country_code_iso3=country_code,
        context=context,
        silver=geolocation_silver,
    )

    config.metadata.update({"column_mapping": column_mapping})

    dq_results_schema_name = f"{schema_name}_{source}_dq_results"
    table_name = f"{id}_{country_code}_{current_timestamp}"

    schema_columns = dq_results.schema.fields
    for col in schema_columns:
        col.nullable = True

    dq_results_table_name = construct_full_table_name(
        dq_results_schema_name,
        table_name,
    )

    create_schema(s, dq_results_schema_name)
    create_delta_table(
        s,
        dq_results_schema_name,
        table_name,
        schema_columns,
        context,
        if_not_exists=True,
    )
    dq_results.write.format("delta").mode("append").saveAsTable(dq_results_table_name)

    convert_dq_checks_to_human_readeable_descriptions_and_upload(
        dq_results=dq_results,
        bronze=df,
        dataset_type=dataset_type,
        config=config,
        context=context,
    )

    dq_pandas = dq_results.toPandas()
    return Output(
        dq_pandas,
        metadata={
            **get_output_metadata(config),
            "row_count": len(dq_pandas),
            "column_mapping": column_mapping,
            "preview": get_table_preview(dq_pandas),
        },
    )


@asset(io_manager_key=ResourceKey.ADLS_JSON_IO_MANAGER.value)
@capture_op_exceptions
async def coverage_data_quality_results_summary(
    context: OpExecutionContext,
    config: FileConfig,
    coverage_data_quality_results: sql.DataFrame,
    spark: PySparkResource,
) -> Output[dict]:
    s: SparkSession = spark.spark_session

    with get_db_context() as db:
        file_upload = db.scalar(
            select(FileUpload).where(FileUpload.id == config.filename_components.id),
        )
        if file_upload is None:
            raise FileNotFoundError(
                f"Database entry for FileUpload with id `{config.filename_components.id}` was not found",
            )
    file_upload = FileUploadConfig.from_orm(file_upload)
    uploaded_columns = list(file_upload.column_to_schema_mapping.values())

    df_raw = s.createDataFrame(
        [],
        StructType(
            [
                StructField(col, StringType())
                for col in file_upload.column_to_schema_mapping
            ]
        ),
    )
    dq_summary_statistics = build_dq_summary_statistics(
        s,
        coverage_data_quality_results,
        df_raw,
        entity="schools",
        dataset_type=f"coverage_{config.filename_components.source}",
    )

    value_maps = aggregate_value_maps_for_pdf(
        coverage_data_quality_results,
        uploaded_columns=uploaded_columns,
    )
    if value_maps:
        dq_summary_statistics["valueMaps"] = value_maps
        context.log.info(
            "Computed PDF valueMaps sections: %s",
            list(value_maps.keys()),
        )

    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
    )

    await send_email_dq_report_with_config(
        dq_results=dq_summary_statistics,
        config=config,
        value_maps=value_maps or None,
        context=context,
    )

    return Output(dq_summary_statistics, metadata=get_output_metadata(config))


@asset(io_manager_key=ResourceKey.ADLS_PANDAS_IO_MANAGER.value)
@capture_op_exceptions
def coverage_dq_passed_rows(
    context: OpExecutionContext,
    coverage_data_quality_results: sql.DataFrame,
    config: FileConfig,
    spark: PySparkResource,
) -> Output[pd.DataFrame]:
    df_passed = dq_split_passed_rows(coverage_data_quality_results, config.dataset_type)

    schema_reference = get_schema_columns_datahub(
        spark.spark_session,
        config.metastore_schema,
    )
    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
        schema_reference=schema_reference,
    )

    df_pandas = df_passed.toPandas()
    return Output(
        df_pandas,
        metadata={
            **get_output_metadata(config),
            "row_count": len(df_pandas),
            "preview": get_table_preview(df_pandas),
        },
    )


@asset(io_manager_key=ResourceKey.ADLS_PANDAS_IO_MANAGER.value)
@capture_op_exceptions
def coverage_dq_failed_rows(
    context: OpExecutionContext,
    coverage_data_quality_results: sql.DataFrame,
    config: FileConfig,
    spark: PySparkResource,
) -> Output[pd.DataFrame]:
    df_failed = dq_split_failed_rows(coverage_data_quality_results, config.dataset_type)

    schema_reference = get_schema_columns_datahub(
        spark.spark_session,
        config.metastore_schema,
    )
    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
        schema_reference=schema_reference,
        df_failed=df_failed,
    )

    df_pandas = df_failed.toPandas()
    return Output(
        df_pandas,
        metadata={
            **get_output_metadata(config),
            "row_count": len(df_pandas),
            "preview": get_table_preview(df_pandas),
        },
    )


@asset(io_manager_key=ResourceKey.ADLS_PANDAS_IO_MANAGER.value)
@capture_op_exceptions
def coverage_bronze(
    context: OpExecutionContext,
    coverage_dq_passed_rows: sql.DataFrame,
    spark: PySparkResource,
    config: FileConfig,
) -> Output[pd.DataFrame]:
    s: SparkSession = spark.spark_session
    source = ic(config.filename_components.source)
    country_code = config.country_code
    silver_schema = construct_schema_name_for_tier("school_coverage", DataTier.SILVER)
    full_silver_table_name = construct_full_table_name(silver_schema, country_code)

    if source == "fb":
        df = fb_transforms(coverage_dq_passed_rows)
    elif source == "itu":  # source == "itu"
        df = itu_transforms(coverage_dq_passed_rows)
    else:
        columns = get_schema_columns(s, config.metastore_schema)
        df = add_missing_columns(coverage_dq_passed_rows, columns)
        df = df.select(*[c.name for c in columns])

    if s.catalog.tableExists(full_silver_table_name):
        s.catalog.refreshTable(full_silver_table_name)
        silver = DeltaTable.forName(s, full_silver_table_name).toDF()
        if source == "fb":
            df = fb_coverage_merge(df, silver)
        elif source == "itu":
            df = itu_coverage_merge(df, silver)

    schema_reference = get_schema_columns_datahub(
        s,
        config.metastore_schema,
    )
    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
        schema_reference=schema_reference,
    )

    for column in config_expectations.TITLE_CASE_COLUMNS:
        if column in df.columns:
            df = df.withColumn(column, f.initcap(f.col(column)))

    df_pandas = df.toPandas()
    return Output(
        df_pandas,
        metadata={
            **get_output_metadata(config),
            "row_count": len(df_pandas),
            "preview": get_table_preview(df_pandas),
        },
    )


@asset
@capture_op_exceptions
def coverage_staging(
    context: OpExecutionContext,
    coverage_bronze: sql.DataFrame,
    adls_file_client: ADLSFileClient,
    spark: PySparkResource,
    config: FileConfig,
) -> Output[None]:
    if coverage_bronze.isEmpty():
        context.log.warning("Skipping staging as there are no passing bronze rows")
        return Output(None)

    schema_reference = get_schema_columns_datahub(
        spark.spark_session,
        config.metastore_schema,
    )
    datahub_emit_metadata_with_exception_catcher(
        context=context,
        config=config,
        spark=spark,
        schema_reference=schema_reference,
    )
    staging_step = StagingStep(
        context,
        config,
        adls_file_client,
        spark.spark_session,
        StagingMode.UPDATE,
    )
    pending = staging_step(coverage_bronze)
    return Output(None, metadata=get_staging_change_type_metadata(pending, config))
