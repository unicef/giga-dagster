from pyspark.sql import functions as f
from src.facilities.combine import combine_facility_tables


def test_shared_columns_stay_unambiguous_and_keep_a_value(spark):
    core = spark.createDataFrame(
        [("id-1", "RWA", "Core name", None)],
        "facility_id_giga string, country_code string, facility_name string, "
        "facility_level string",
    )
    extension = spark.createDataFrame(
        [("id-1", "RWA", "Hospital", "Secondary")],
        "facility_id_giga string, country_code string, "
        "facility_health_type_govt string, facility_level string",
    )

    combined = combine_facility_tables(core, extension)

    assert combined.columns.count("country_code") == 1
    assert combined.columns.count("facility_level") == 1
    row = combined.select(
        "country_code",
        "facility_name",
        "facility_level",
        "facility_health_type_govt",
    ).collect()[0]
    assert row.country_code == "RWA"
    assert row.facility_name == "Core name"
    assert row.facility_level == "Secondary"
    assert row.facility_health_type_govt == "Hospital"


def test_core_value_remains_when_the_member_row_is_absent(spark):
    core = spark.createDataFrame(
        [("id-1", "RWA")],
        "facility_id_giga string, country_code string",
    )
    extension = spark.createDataFrame(
        [],
        "facility_id_giga string, country_code string",
    )

    combined = combine_facility_tables(core, extension)
    row = combined.filter(f.col("country_code") == "RWA").collect()[0]

    assert row.facility_id_giga == "id-1"
    assert row.country_code == "RWA"
