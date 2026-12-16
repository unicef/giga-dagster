import geopandas as gpd
import numpy as np
import pandas as pd
from gigaspatial.config import config as gigaspatial_config
from gigaspatial.core.io import ADLSDataStore
from gigaspatial.generators.poi import PoiViewGenerator
from gigaspatial.processing.algorithms import build_distance_graph
from pyspark import sql
from pyspark.sql import functions as f
from pyspark.sql.types import LongType, StringType, StructField, StructType

from dagster import OpExecutionContext
from src.data_quality_checks.location_grouping import (
    DUPLICATE_REPORT_DISPLAY_COLUMNS,
    MASTER_ROW_NUM,
    MEMBER_IDENTITY_SCHEMA,
    assign_proximity_groups,
    join_pandas_result_to_spark,
    to_spark_safe,
)
from src.settings import settings
from src.utils.logger import get_context_with_fallback_logger

UNINHABITED_DISTANCE_THRESHOLD_M = 150

BUILT_SURFACE_THRESHOLD_M2 = 1.0

BUILT_SURFACE_BUFFER_M = 150

PROXIMITY_DUPLICATE_THRESHOLD_M = 50

# GHSL SMOD classes 21-30 (suburban through urban centre); everything below is rural.
# Ref: https://ghsl.jrc.ec.europa.eu/ghs_smod2023.php
SMOD_URBAN_CLASSES = {21, 22, 23, 30}

CONTEXT_RADII_M = [1000, 2000, 3000, 5000, 10000]


def _get_data_store() -> ADLSDataStore:
    """Return a giga-spatial ADLSDataStore scoped to giga-spatial usage."""
    if settings.GIGASPATIAL_ROOT_DATA_DIR:
        gigaspatial_config.set_path("root", settings.GIGASPATIAL_ROOT_DATA_DIR)
    return ADLSDataStore(
        container=settings.GIGASPATIAL_ADLS_CONTAINER,
        account_url=f"https://{settings.AZURE_BLOB_SAS_HOST}/",
        sas_token=settings.GIGASPATIAL_ADLS_SAS_TOKEN,
    )


def _spark_to_pandas_coords(df: sql.DataFrame) -> pd.DataFrame:
    """Extract facility_id_giga, facility_id_govt, DUPLICATE_REPORT_DISPLAY_COLUMNS,
    and the out-of-country flag when present, from Spark DF to Pandas."""
    columns = ["facility_id_giga"]
    for column in ["facility_id_govt", *DUPLICATE_REPORT_DISPLAY_COLUMNS]:
        if column in df.columns:
            columns.append(column)
    if "dq_is_not_within_country" in df.columns:
        columns.append("dq_is_not_within_country")
    if "row_num" in df.columns:
        columns.append("row_num")
    pdf = df.select(*columns).toPandas()
    pdf["geo_latitude"] = pd.to_numeric(pdf["geo_latitude"], errors="coerce")
    pdf["geo_longitude"] = pd.to_numeric(pdf["geo_longitude"], errors="coerce")
    return pdf


def _drop_out_of_country(pdf: pd.DataFrame, logger, check_name: str) -> pd.DataFrame:
    """Drop rows flagged outside the country boundary (``dq_is_not_within_country == 1``)"""

    if "dq_is_not_within_country" not in pdf.columns:
        return pdf
    outside = pdf["dq_is_not_within_country"] == 1
    if outside.any():
        logger.info(
            f"{check_name}: dropping {int(outside.sum())} out-of-country rows "
            f"(dq_is_not_within_country == 1)"
        )
    return pdf[~outside].copy()


def _get_valid_coords_mask(pdf: pd.DataFrame) -> pd.Series:
    """Return a boolean mask for rows with valid (non-null, non-NaN) coordinates."""
    return (
        pdf["geo_latitude"].notna()
        & pdf["geo_longitude"].notna()
        & pdf["geo_latitude"].between(-90, 90)
        & pdf["geo_longitude"].between(-180, 180)
    )


def _log_coordinate_summary(
    logger,
    check_name: str,
    total_rows: int,
    valid_rows: int,
) -> None:
    logger.info(
        f"{check_name}: coordinates total={total_rows}, valid={valid_rows}, invalid={total_rows - valid_rows}"
    )


def _log_non_null_counts(
    logger, check_name: str, pdf: pd.DataFrame, columns: list[str]
):
    counts = {col: int(pdf[col].notna().sum()) for col in columns if col in pdf.columns}
    logger.info(f"{check_name}: non-null output counts={counts}")


def _log_coord_finiteness(
    logger, check_name: str, pdf: pd.DataFrame, dump_offending: bool = False
) -> None:
    """Log coordinate finiteness diagnostics to pin down 'data must be finite' errors.

    ``pdf`` is expected to already be coordinate-masked, so any non-finite/pole value
    or duplicate/null id logged here is what reaches the distance-graph builder.
    """
    lat = pd.to_numeric(pdf["geo_latitude"], errors="coerce")
    lon = pd.to_numeric(pdf["geo_longitude"], errors="coerce")
    lat_nonfinite = ~np.isfinite(lat)
    lon_nonfinite = ~np.isfinite(lon)
    at_pole = lat.abs() >= 90
    logger.info(
        f"{check_name}: coord finiteness rows={len(pdf)} "
        f"lat[min={lat.min()}, max={lat.max()}] lon[min={lon.min()}, max={lon.max()}] "
        f"nonfinite_lat={int(lat_nonfinite.sum())} nonfinite_lon={int(lon_nonfinite.sum())} "
        f"at_pole={int(at_pole.sum())} "
        f"null_id={int(pdf['facility_id_giga'].isna().sum())} "
        f"dup_id={int(pdf['facility_id_giga'].duplicated().sum())}"
    )
    if dump_offending:
        offending = pdf[lat_nonfinite | lon_nonfinite | at_pole]
        logger.error(
            f"{check_name}: offending coordinate rows ({len(offending)}): "
            f"{offending[['facility_id_giga', 'geo_latitude', 'geo_longitude']].head(20).to_dict('records')}"
        )


def _points_to_gdf(points: pd.DataFrame, logger, check_name: str):
    """Sanitised GeoDataFrame of POIs, indexed by facility_id_giga.

    Returns None when nothing usable is left.
    """
    pdf = points.copy()
    pdf["geo_latitude"] = pd.to_numeric(pdf["geo_latitude"], errors="coerce")
    pdf["geo_longitude"] = pd.to_numeric(pdf["geo_longitude"], errors="coerce")
    pdf = _prepare_poi_points(
        pdf[_get_valid_coords_mask(pdf)].copy(), logger, check_name
    )
    if pdf.empty:
        logger.warning(f"{check_name}: no valid coordinates")
        return None

    return gpd.GeoDataFrame(
        {"poi_id": pdf["facility_id_giga"].astype(str)},
        geometry=gpd.points_from_xy(pdf["geo_longitude"], pdf["geo_latitude"]),
        crs="EPSG:4326",
    ).set_index("poi_id")


def _prepare_poi_points(
    pdf_valid: pd.DataFrame, logger, check_name: str
) -> pd.DataFrame:
    """Drop null and duplicate ``facility_id_giga`` rows so it can be used as a unique
    ``poi_id_column``.

    Deduping is safe: ``facility_id_giga`` is a deterministic hash of the coordinates
    (among other fields), so rows sharing an id share coordinates and therefore the
    same mapped result. Results are joined back onto the full DataFrame by
    ``facility_id_giga``, which fans the single computed value out to every row that
    shares the id; rows with a null id can never be mapped and stay null.
    """
    before = len(pdf_valid)
    prepared = pdf_valid[pdf_valid["facility_id_giga"].notna()].drop_duplicates(
        subset="facility_id_giga", keep="first"
    )
    null_ids = before - int(pdf_valid["facility_id_giga"].notna().sum())
    logger.info(
        f"{check_name}: poi points {before} -> {len(prepared)} "
        f"(dropped {null_ids} null-id, {before - null_ids - len(prepared)} duplicate-id rows)"
    )
    return prepared


def _null_guard_int(df: sql.DataFrame, col_name: str) -> sql.DataFrame:
    """Set column to NULL for rows with invalid coordinates, then cast to int."""
    df = df.withColumn(
        col_name,
        f.when(
            f.col("geo_latitude").isNull()
            | f.isnan(f.col("geo_latitude"))
            | f.col("geo_longitude").isNull()
            | f.isnan(f.col("geo_longitude")),
            f.lit(None).cast("int"),
        ).otherwise(f.col(col_name)),
    )
    return df.withColumn(col_name, f.col(col_name).cast("int"))


def _null_guard_long(df: sql.DataFrame, col_name: str) -> sql.DataFrame:
    """Set column to NULL for rows with invalid coordinates, then cast to long."""
    df = df.withColumn(
        col_name,
        f.when(
            f.col("geo_latitude").isNull()
            | f.isnan(f.col("geo_latitude"))
            | f.col("geo_longitude").isNull()
            | f.isnan(f.col("geo_longitude")),
            f.lit(None).cast("long"),
        ).otherwise(f.col(col_name)),
    )
    return df.withColumn(col_name, f.col(col_name).cast("long"))


def _null_guard_string(df: sql.DataFrame, col_name: str) -> sql.DataFrame:
    """Set column to NULL for rows with invalid coordinates (string type)."""
    return df.withColumn(
        col_name,
        f.when(
            f.col("geo_latitude").isNull()
            | f.isnan(f.col("geo_latitude"))
            | f.col("geo_longitude").isNull()
            | f.isnan(f.col("geo_longitude")),
            f.lit(None).cast("string"),
        ).otherwise(f.col(col_name)),
    )


class POIContextEnricher(PoiViewGenerator):
    """Enriches POIs with contextual geospatial features from giga-spatial.

    Adds:
        - uninhabited, suspect
        - duplicate_{threshold}_flag / _group_id / _count
        - settlement_type
        - pop_within_{n}km
        - poi_count_{n}km
    """

    def __init__(
        self,
        points: pd.DataFrame,
        country_code_iso3: str,
        poi_id_column: str = "poi_id",
        data_store: ADLSDataStore = None,
        logger=None,
        radii_meters: list[int] = None,
        duplicate_threshold_m: int = PROXIMITY_DUPLICATE_THRESHOLD_M,
        reference_points: pd.DataFrame = None,
    ):
        # giga-spatial only auto-detects keyword-named coordinate columns.
        points = points.rename(
            columns={"geo_latitude": "latitude", "geo_longitude": "longitude"}
        )
        super().__init__(
            points=points,
            poi_id_column=poi_id_column,
            data_store=data_store,
        )
        self.country_code_iso3 = country_code_iso3
        self.radii_meters = radii_meters or CONTEXT_RADII_M
        self.duplicate_threshold_m = duplicate_threshold_m
        # Reference points take part in the proximity graph only — never in the
        # raster enrichments, which stay scoped to the uploaded rows.
        self.reference_points = reference_points
        self.log = logger or self.logger
        # Full 50m graph membership (file + master), flag==1 only. Populated by
        # add_duplicate_groups; used to build the duplicates report, separately from
        # self.view which only ever carries the upload's own rows.
        self.duplicate_group_members = pd.DataFrame(
            columns=["facility_id_giga", "group_id", "count", "source"]
        )

    @property
    def uninhabited_columns(self) -> list[str]:
        return ["uninhabited", "suspect"]

    @property
    def duplicate_columns(self) -> list[str]:
        t = self.duplicate_threshold_m
        return [
            f"duplicate_{t}_flag",
            f"duplicate_{t}_group_id",
            f"duplicate_{t}_count",
            f"duplicate_{t}_in_dataset",
        ]

    @property
    def settlement_columns(self) -> list[str]:
        return ["settlement_type"]

    @property
    def population_columns(self) -> list[str]:
        return [f"pop_within_{r // 1000}km" for r in self.radii_meters]

    @property
    def density_columns(self) -> list[str]:
        return [f"poi_count_{r // 1000}km" for r in self.radii_meters]

    def add_uninhabited_flags(self) -> None:
        """Flag POIs with no built environment nearby.

        ``uninhabited`` requires every available signal to agree, ``suspect`` requires
        any. A POI with no signal at all stays NULL rather than False: in a DQ context
        "not evaluated" must stay distinguishable from "evaluated, clean".
        """
        search_radius = UNINHABITED_DISTANCE_THRESHOLD_M
        self.log.info(f"Mapping nearest buildings within {search_radius}m...")
        self.find_nearest_buildings(
            country=self.country_code_iso3,
            search_radius=search_radius,
        )
        self.log.info("Mapping built surface area (GHSL GHS_BUILT_S)...")
        self.map_built_s(map_radius_meters=BUILT_SURFACE_BUFFER_M)

        view = self.view.copy()
        self.log.info(f"Uninhabited flags: giga-spatial columns={list(view.columns)}")

        # Each signal contributes a (condition, availability) pair so that a missing
        # value is excluded from the all/any reduction instead of counting as False.
        # nearest_building_distance_m is deliberately unused: wherever it is non-null,
        # "distance > search_radius" is the exact complement of building_within, so it
        # would add a duplicate vote and skew the all/any reduction.
        signals = []
        within_column = f"building_within_{search_radius}m"
        if within_column in view.columns:
            available = view[within_column].notna()
            signals.append((~view[within_column].fillna(False).astype(bool), available))
        if "built_surface_m2" in view.columns:
            available = view["built_surface_m2"].notna()
            signals.append(
                (view["built_surface_m2"] < BUILT_SURFACE_THRESHOLD_M2, available)
            )

        if not signals:
            self.log.warning("No built environment signals available")
            for column in self.uninhabited_columns:
                view[column] = pd.NA
            self._update_view(view[["poi_id"] + self.uninhabited_columns])
            return

        available_count = sum(avail.astype(int) for _, avail in signals)
        agreeing_count = sum((cond & avail).astype(int) for cond, avail in signals)
        evaluated = available_count > 0

        view["uninhabited"] = (
            pd.Series(
                np.where(agreeing_count == available_count, 1, 0), index=view.index
            )
            .where(evaluated)
            .astype("Int64")
        )
        view["suspect"] = (
            pd.Series(np.where(agreeing_count > 0, 1, 0), index=view.index)
            .where(evaluated)
            .astype("Int64")
        )

        self._update_view(view[["poi_id"] + self.uninhabited_columns])

    def add_duplicate_groups(self) -> None:
        """Cluster POIs that sit within ``duplicate_threshold_m`` of each other.

        When ``reference_points`` are supplied they join the distance graph so that
        an uploaded school duplicating one already in silver is detected, but they
        are dropped before the result is written back to the view.
        """
        threshold = self.duplicate_threshold_m
        self.log.info(f"Detecting duplicate locations within {threshold}m...")

        flag_column, group_column, count_column, in_dataset_column = (
            self.duplicate_columns
        )

        gdf = self.to_geodataframe().set_index("poi_id")
        upload_ids = set(gdf.index.astype(str))
        graph_gdf = self._with_reference_points(gdf)
        # exclude_same_index is set rather than left to build_distance_graph's
        # left_df.equals(right_df) auto-detection: the view carries nullable dtypes by
        # this point, and a False there would give every node a self-loop, which
        # nx.degree counts as 2.
        G = build_distance_graph(
            graph_gdf, graph_gdf, threshold, exclude_same_index=True
        )
        self.log.info(
            f"Duplicate groups: graph nodes={G.number_of_nodes()}, edges={G.number_of_edges()}"
        )

        groups = assign_proximity_groups(G).set_index("facility_id_giga")

        members = groups[groups["flag"] == 1].reset_index()
        members["source"] = (
            members["facility_id_giga"]
            .astype(str)
            .map(lambda i: "file" if i in upload_ids else "master")
        )
        # Report groups involving at least one uploaded row; a group made up
        # entirely of pre-existing master schools isn't relevant to this upload.
        uploaded_group_ids = members.loc[members["source"] == "file", "group_id"]
        members = members[members["group_id"].isin(uploaded_group_ids)]
        self.duplicate_group_members = members[
            ["facility_id_giga", "group_id", "count", "source"]
        ]

        view = self.view.copy()
        poi_ids = view["poi_id"].astype(str)

        # .map yields NaN for ids absent from the graph, which Int64 carries
        # through as <NA> — "not evaluated" stays distinct from "no neighbour".
        view[flag_column] = poi_ids.map(groups["flag"]).astype("Int64")
        view[group_column] = poi_ids.map(groups["group_id"])
        view[count_column] = poi_ids.map(groups["count"]).astype("Int64")

        # Whether any neighbour is a school already in the dataset rather than
        # another row of this upload.
        in_dataset = pd.Series(
            {
                node: int(any(str(n) not in upload_ids for n in G.neighbors(node)))
                for node in G.nodes()
            },
            dtype="Int64",
        )
        view[in_dataset_column] = poi_ids.map(in_dataset).astype("Int64")

        self.log.info(
            f"Duplicate groups: {int(groups['flag'].sum())} POIs in "
            f"{int(groups['group_id'].nunique())} groups"
        )
        self._update_view(view[["poi_id"] + self.duplicate_columns])

    def _with_reference_points(self, gdf):
        """Append the reference points to ``gdf`` for graph building only."""
        if self.reference_points is None or self.reference_points.empty:
            return gdf

        # Reference points get the same sanitisation as the upload's: an
        # out-of-range coordinate or a null id would otherwise reach
        # build_distance_graph and take down the whole check.
        reference = _points_to_gdf(
            self.reference_points, self.log, "Reference points"
        ).to_crs(gdf.crs)
        if reference is None:
            return gdf

        reference = reference[~reference.index.isin(gdf.index.astype(str))]

        self.log.info(f"Duplicate groups: +{len(reference)} silver reference points")
        return pd.concat([gdf[["geometry"]], reference[["geometry"]]])

    def add_settlement_classification(self) -> None:
        """Classify POIs as Urban/Rural from the GHSL Settlement Model."""
        self.log.info("Mapping GHSL Settlement Model (SMOD)...")
        self.map_smod(output_column="smod_class")

        view = self.view.copy()
        if "smod_class" not in view.columns:
            self.log.warning("No SMOD data available")
            view["settlement_type"] = pd.NA
            self._update_view(view[["poi_id"] + self.settlement_columns])
            return

        smod = view["smod_class"].astype("Int64")
        view["settlement_type"] = pd.Series(
            np.where(smod.isin(SMOD_URBAN_CLASSES), "Urban", "Rural"), index=view.index
        ).where(smod.notna())

        self._update_view(view[["poi_id"] + self.settlement_columns])

    def add_population_context(self) -> None:
        """Add WorldPop population counts at each radius.

        Only ``resolution`` is passed explicitly; ``map_wp_pop`` fans its **kwargs into
        map_zonal_stats/TifProcessor as well as the handler, so the remaining WorldPop
        selectors are left on their handler defaults (GR2 / pop / 2025 / constrained).
        """
        for radius in self.radii_meters:
            column = f"pop_within_{radius // 1000}km"
            self.log.info(f"Computing {column} (radius={radius}m)...")
            # Isolated per radius so one unavailable raster nulls only its own column.
            try:
                self.map_wp_pop(
                    country=self.country_code_iso3,
                    map_radius_meters=radius,
                    resolution=1000,
                    predicate="centroid_within",
                    output_column=column,
                )
            except Exception as e:
                self.log.error(f"Population context failed for {column}: {e}")

    def add_poi_density(self) -> None:
        """Count neighbouring POIs within each radius."""
        for radius in self.radii_meters:
            column = f"poi_count_{radius // 1000}km"
            self.log.info(f"Computing {column} (radius={radius}m)...")

            # Isolated per radius so one failure nulls only its own column.
            try:
                # poi_id is dropped because map_zonal_stats uses it as the zone id column.
                result = self.map_zonal_stats(
                    data=self.to_geodataframe().drop(columns="poi_id"),
                    stat="count",
                    map_radius_meters=radius,
                    output_column=column,
                )
                # Each buffer contains its own POI.
                result[column] = result[column] - 1

                # map_zonal_stats returns a frame rather than updating the view itself.
                self._update_view(result)
            except Exception as e:
                self.log.error(f"POI density failed for {column}: {e}")


GEOSPATIAL_COLUMN_MAPPING = {
    "uninhabited": "dq_is_in_uninhabited_area",
    "suspect": "dq_is_suspect_location",
    f"duplicate_{PROXIMITY_DUPLICATE_THRESHOLD_M}_flag": "dq_duplicate_group_flag_50m",
    f"duplicate_{PROXIMITY_DUPLICATE_THRESHOLD_M}_group_id": "dq_duplicate_group_id_50m",
    f"duplicate_{PROXIMITY_DUPLICATE_THRESHOLD_M}_count": "dq_duplicate_group_count_50m",
    f"duplicate_{PROXIMITY_DUPLICATE_THRESHOLD_M}_in_dataset": "dq_duplicate_group_in_dataset_50m",
    "settlement_type": "rurban_detected",
    **{
        f"pop_within_{r // 1000}km": f"pop_within_{r // 1000}km"
        for r in CONTEXT_RADII_M
    },
    **{
        f"poi_count_{r // 1000}km": f"schools_within_{r // 1000}km"
        for r in CONTEXT_RADII_M
    },
}

GEOSPATIAL_INT_COLUMNS = [
    "dq_is_in_uninhabited_area",
    "dq_is_suspect_location",
    "dq_duplicate_group_flag_50m",
    "dq_duplicate_group_count_50m",
    "dq_duplicate_group_in_dataset_50m",
    *[f"schools_within_{r // 1000}km" for r in CONTEXT_RADII_M],
]

GEOSPATIAL_LONG_COLUMNS = [f"pop_within_{r // 1000}km" for r in CONTEXT_RADII_M]

GEOSPATIAL_STRING_COLUMNS = [
    "rurban_detected",
    "dq_duplicate_group_id_50m",
]

GEOSPATIAL_COLUMNS = (
    GEOSPATIAL_INT_COLUMNS + GEOSPATIAL_LONG_COLUMNS + GEOSPATIAL_STRING_COLUMNS
)


def _geospatial_result_schema() -> StructType:
    """Explicit schema so all-null result columns still get a usable Spark type.

    Driven off GEOSPATIAL_COLUMNS in order, so reordering that list cannot silently
    shift values between columns of the same type.
    """
    types = {c: StringType() for c in GEOSPATIAL_STRING_COLUMNS}
    types.update(
        {c: LongType() for c in GEOSPATIAL_INT_COLUMNS + GEOSPATIAL_LONG_COLUMNS}
    )
    return StructType(
        [StructField("facility_id_giga", StringType(), True)]
        + [StructField(c, types[c], True) for c in GEOSPATIAL_COLUMNS]
    )


def _null_geospatial_columns(df: sql.DataFrame) -> sql.DataFrame:
    for column in GEOSPATIAL_INT_COLUMNS:
        df = df.withColumn(column, f.lit(None).cast("int"))
    for column in GEOSPATIAL_LONG_COLUMNS:
        df = df.withColumn(column, f.lit(None).cast("long"))
    for column in GEOSPATIAL_STRING_COLUMNS:
        df = df.withColumn(column, f.lit(None).cast("string"))
    return df


def _apply_column_mapping(
    result_pdf: pd.DataFrame, view: pd.DataFrame, mapping: dict[str, str]
) -> None:
    for source, target in mapping.items():
        result_pdf[target] = view[source] if source in view.columns else pd.NA


def build_proximity_graph(
    points: pd.DataFrame,
    threshold_m: int = PROXIMITY_DUPLICATE_THRESHOLD_M,
    context: OpExecutionContext = None,
):
    """Distance graph over ``points`` (facility_id_giga, geo_latitude, geo_longitude)."""
    logger = get_context_with_fallback_logger(context)

    gdf = _points_to_gdf(points, logger, "Proximity graph")
    if gdf is None:
        return None

    graph = build_distance_graph(gdf, gdf, threshold_m, exclude_same_index=True)
    logger.info(
        f"Proximity graph: nodes={graph.number_of_nodes()}, "
        f"edges={graph.number_of_edges()}"
    )
    return graph


_IDENTITY_COLUMNS = [
    "facility_id_giga",
    "facility_id_govt",
    *DUPLICATE_REPORT_DISPLAY_COLUMNS,
]


def _build_duplicate_50m_members(
    members: pd.DataFrame,
    file_points: pd.DataFrame,
    spark: sql.SparkSession,
    reference_points: pd.DataFrame = None,
) -> sql.DataFrame:
    """Attach facility_id_govt/geo_latitude/geo_longitude to 50m duplicate group members.

    ``members`` (from ``POIContextEnricher.duplicate_group_members``) only has ids —
    file-side identities come from ``file_points`` (already-materialized pandas
    coordinates), master-side from ``reference_points``.
    """
    schema = (
        f"{MEMBER_IDENTITY_SCHEMA}, duplicate_group_id_50m string, "
        "duplicate_group_count_50m int"
    )
    if members.empty:
        return spark.createDataFrame([], schema)

    identity_columns_with_row_num = [*_IDENTITY_COLUMNS, "row_num"]
    for column in identity_columns_with_row_num:
        if column not in file_points.columns:
            file_points = file_points.copy()
            file_points[column] = pd.NA
        if reference_points is not None and column not in reference_points.columns:
            reference_points = reference_points.copy()
            reference_points[column] = pd.NA
    file_ids = set(members.loc[members["source"] == "file", "facility_id_giga"])
    if file_ids:
        file_identities = file_points[
            file_points["facility_id_giga"].astype(str).isin(file_ids)
        ][identity_columns_with_row_num]
    else:
        file_identities = pd.DataFrame(columns=identity_columns_with_row_num)

    if reference_points is not None:
        master_ids = set(members.loc[members["source"] == "master", "facility_id_giga"])
        master_identities = reference_points[
            reference_points["facility_id_giga"].astype(str).isin(master_ids)
        ][_IDENTITY_COLUMNS].copy()
        master_identities["row_num"] = MASTER_ROW_NUM
    else:
        master_identities = pd.DataFrame(columns=identity_columns_with_row_num)

    identities = pd.concat([file_identities, master_identities], ignore_index=True)
    identities["facility_id_giga"] = identities["facility_id_giga"].astype(str)

    result = members.merge(identities, on="facility_id_giga", how="inner").rename(
        columns={
            "group_id": "duplicate_group_id_50m",
            "count": "duplicate_group_count_50m",
        }
    )
    result_pdf = to_spark_safe(
        result[
            [
                "facility_id_govt",
                *DUPLICATE_REPORT_DISPLAY_COLUMNS,
                "source",
                "row_num",
                "duplicate_group_id_50m",
                "duplicate_group_count_50m",
            ]
        ],
        int_columns=["duplicate_group_count_50m", "row_num"],
        string_columns=["duplicate_group_id_50m"],
    )
    return spark.createDataFrame(result_pdf, schema=schema)


def _record_duplicate_50m_members(
    extra_outputs: dict,
    enricher: "POIContextEnricher",
    file_points: pd.DataFrame,
    spark: sql.SparkSession,
    reference_points: pd.DataFrame,
) -> None:
    """No-op when the caller isn't collecting extra outputs."""
    if extra_outputs is None:
        return
    extra_outputs["duplicate_50m_members"] = _build_duplicate_50m_members(
        enricher.duplicate_group_members, file_points, spark, reference_points
    )


def run_geospatial_checks(
    df: sql.DataFrame,
    country_code_iso3: str,
    context: OpExecutionContext = None,
    reference_points: pd.DataFrame = None,
    extra_outputs: dict = None,
) -> sql.DataFrame:
    """Orchestrate all geospatial checks against a single shared POI view.

    Builds one POIContextEnricher, runs each enrichment step in isolation so that a
    giga-spatial failure nulls only its own columns, then joins the whole result back
    to Spark once.
    """
    logger = get_context_with_fallback_logger(context)
    logger.info(f"Starting geospatial checks for country={country_code_iso3}...")
    logger.info(f"GIGASPATIAL_ROOT_DATA_DIR={settings.GIGASPATIAL_ROOT_DATA_DIR}")

    required_columns = {"facility_id_giga", "geo_latitude", "geo_longitude"}
    if not required_columns.issubset(df.columns):
        logger.info(
            "Skipping geospatial checks — missing columns: "
            f"{required_columns - set(df.columns)}"
        )
        return _null_geospatial_columns(df)

    initial_count = df.count()
    logger.info(f"Input rows: {initial_count}")

    pdf = _spark_to_pandas_coords(df)
    valid_mask = _get_valid_coords_mask(pdf)
    pdf_valid = pdf[valid_mask].copy()
    _log_coordinate_summary(logger, "Geospatial checks", len(pdf), len(pdf_valid))

    pdf_valid = _drop_out_of_country(pdf_valid, logger, "Geospatial checks")

    poi_points = _prepare_poi_points(pdf_valid, logger, "Geospatial checks")
    if poi_points.empty:
        logger.warning("No valid coordinates found for geospatial checks")
        return _null_geospatial_columns(df)

    _log_coord_finiteness(logger, "Geospatial checks", poi_points)

    try:
        enricher = POIContextEnricher(
            points=poi_points,
            country_code_iso3=country_code_iso3,
            poi_id_column="facility_id_giga",
            data_store=_get_data_store(),
            logger=logger,
            reference_points=reference_points,
        )
    except Exception as e:
        logger.error(f"Could not build POI view: {e}")
        return _null_geospatial_columns(df)

    steps = [
        ("Uninhabited area check", enricher.add_uninhabited_flags),
        ("Proximity duplicate check", enricher.add_duplicate_groups),
        ("SMOD classification", enricher.add_settlement_classification),
        ("Population context check", enricher.add_population_context),
        ("Surrounding schools check", enricher.add_poi_density),
    ]
    for name, step in steps:
        try:
            step()
        except Exception as e:
            logger.error(f"{name} failed: {e}")

    _record_duplicate_50m_members(
        extra_outputs, enricher, pdf_valid, df.sparkSession, reference_points
    )

    view = enricher.view
    result_pdf = pd.DataFrame({"facility_id_giga": view["poi_id"]})
    _apply_column_mapping(result_pdf, view, GEOSPATIAL_COLUMN_MAPPING)

    _log_non_null_counts(logger, "Geospatial checks", result_pdf, GEOSPATIAL_COLUMNS)

    existing = [c for c in GEOSPATIAL_COLUMNS if c in df.columns]
    if existing:
        logger.info(f"Dropping pre-existing geospatial columns: {existing}")
        df = df.drop(*existing)

    df = join_pandas_result_to_spark(
        df,
        to_spark_safe(
            result_pdf,
            GEOSPATIAL_INT_COLUMNS + GEOSPATIAL_LONG_COLUMNS,
            GEOSPATIAL_STRING_COLUMNS,
        ),
        GEOSPATIAL_COLUMNS,
        schema=_geospatial_result_schema(),
    )

    for column in GEOSPATIAL_INT_COLUMNS:
        df = _null_guard_int(df, column)
    for column in GEOSPATIAL_LONG_COLUMNS:
        df = _null_guard_long(df, column)
    for column in GEOSPATIAL_STRING_COLUMNS:
        df = _null_guard_string(df, column)

    final_count = df.count()
    logger.info(f"Geospatial checks complete. Rows: {initial_count} -> {final_count}")
    return df
