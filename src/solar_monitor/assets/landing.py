"""Landing: copy the OEDI source files into data/raw/ without changing any values.

Each measurement CSV becomes one Parquet file with the same columns. Each system's
metadata JSON is copied byte for byte, then flattened to one row per metric (decision 14).
Dagster asset checks verify the flattening and that every CSV column is described in it.
"""

import hashlib
import json
import re
import shutil

import dagster as dg
import pandas as pd

from solar_monitor import config

METRIC_ID_SUFFIX = re.compile(r"_(\d+)$")

# Fields every metric in a PVDAQ metadata file is expected to carry.
METRIC_FIELDS = [
    "metric_id",
    "sensor_name",
    "common_name",
    "raw_units",
    "units",
    "calc_scale",
    "calc_offset",
    "calc_details",
    "aggregation_type",
    "source_type",
    "source_id",
    "comments",
    "offline",
]


def _sha256(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _metric_id_from_name(name: str) -> int | None:
    match = METRIC_ID_SUFFIX.search(name)
    return int(match.group(1)) if match else None


def oedi_files_key(system_id: int) -> dg.AssetKey:
    return dg.AssetKey(["oedi", f"{system_id}_files"])


def raw_key(table_name: str) -> dg.AssetKey:
    # Matches the dbt source `raw`, so dagster-dbt links dbt staging to these assets.
    return dg.AssetKey(["raw", table_name])


# ---------------------------------------------------------------------------
# Source files: external assets. Dagster shows them in the graph but does not
# produce them; they were downloaded by hand. A download asset can replace them.
# ---------------------------------------------------------------------------

oedi_file_specs = [
    dg.AssetSpec(
        oedi_files_key(system_id),
        description=f"System {system_id} CSVs and metadata JSON from the OEDI PVDAQ data lake, "
        f"in {config.SOURCE_DIR.relative_to(config.REPO_ROOT)}/.",
        group_name="sources",
    )
    for system_id in config.SYSTEM_IDS
]


# ---------------------------------------------------------------------------
# Measurement CSVs -> Parquet
# ---------------------------------------------------------------------------


def _make_raw_csv_asset(src: config.SourceFile) -> dg.AssetsDefinition:
    @dg.asset(
        key=raw_key(src.table_name),
        deps=[oedi_files_key(src.system_id)],
        group_name="landing",
        kinds={"parquet"},
        description=f"{src.csv_name} as Parquet. Same columns and values; "
        f"`{config.TIMESTAMP_COLUMN}` parsed as a local timestamp without time zone.",
    )
    def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        header = pd.read_csv(src.csv_path, nrows=0).columns
        value_columns = [c for c in header if c != config.TIMESTAMP_COLUMN]
        # Reading every value column as float64 fails loudly on any non-numeric text.
        df = pd.read_csv(
            src.csv_path,
            dtype={c: "float64" for c in value_columns} | {config.TIMESTAMP_COLUMN: "string"},
        )
        df[config.TIMESTAMP_COLUMN] = pd.to_datetime(
            df[config.TIMESTAMP_COLUMN], format="%Y-%m-%d %H:%M:%S"
        )

        src.parquet_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(src.parquet_path, index=False)

        ts = df[config.TIMESTAMP_COLUMN]
        return dg.MaterializeResult(
            metadata={
                "row_count": len(df),
                "value_columns": len(value_columns),
                "first_measured_on": str(ts.min()),
                "last_measured_on": str(ts.max()),
                "duplicate_timestamps": int(ts.duplicated().sum()),
                "null_values": int(df[value_columns].isna().sum().sum()),
                "source_sha256": _sha256(src.csv_path),
                "path": dg.MetadataValue.path(str(src.parquet_path)),
            }
        )

    return _asset


def _make_columns_known_check(src: config.SourceFile) -> dg.AssetChecksDefinition:
    @dg.asset_check(
        asset=raw_key(src.table_name),
        name="columns_described_in_metadata",
        additional_deps=[raw_key(f"{src.system_id}_metadata_metrics")],
        description="Every value column ends in a metric ID that appears in the system's metadata.",
    )
    def _check() -> dg.AssetCheckResult:
        columns = pd.read_parquet(src.parquet_path).columns.drop(config.TIMESTAMP_COLUMN)
        known = set(pd.read_parquet(config.metadata_metrics_parquet(src.system_id))["metric_id"])
        no_id = [c for c in columns if _metric_id_from_name(c) is None]
        unknown = [c for c in columns if _metric_id_from_name(c) not in known and c not in no_id]
        return dg.AssetCheckResult(
            passed=not no_id and not unknown,
            metadata={
                "columns_checked": len(columns),
                "columns_without_metric_id": ", ".join(no_id) or "none",
                "columns_not_in_metadata": ", ".join(unknown) or "none",
            },
        )

    return _check


raw_csv_assets = [_make_raw_csv_asset(src) for src in config.SOURCE_FILES]
raw_csv_checks = [_make_columns_known_check(src) for src in config.SOURCE_FILES]


# ---------------------------------------------------------------------------
# Metadata JSON: untouched copy, then a flattened table with checks
# ---------------------------------------------------------------------------


def _make_metadata_assets(system_id: int) -> list:
    json_key = raw_key(f"{system_id}_metadata_json")
    metrics_key = raw_key(f"{system_id}_metadata_metrics")

    @dg.asset(
        key=json_key,
        deps=[oedi_files_key(system_id)],
        group_name="landing",
        kinds={"json"},
        description=f"Byte-for-byte copy of {system_id}_system_metadata.json.",
    )
    def metadata_json() -> dg.MaterializeResult:
        target = config.metadata_json_copy(system_id)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(config.metadata_json_source(system_id), target)
        return dg.MaterializeResult(
            metadata={
                "sha256": _sha256(target),
                "path": dg.MetadataValue.path(str(target)),
            }
        )

    @dg.asset(
        key=metrics_key,
        deps=[json_key],
        group_name="landing",
        kinds={"parquet"},
        description="The metadata's `Metrics` section flattened to one row per metric. "
        "`metric_key` is the original dictionary key, which can differ from the CSV header.",
    )
    def metadata_metrics() -> dg.MaterializeResult:
        metrics = json.loads(config.metadata_json_copy(system_id).read_text())["Metrics"]
        rows = [
            {"system_id": system_id, "metric_key": key} | {f: m.get(f) for f in METRIC_FIELDS}
            for key, m in metrics.items()
        ]
        df = pd.DataFrame(rows).astype(
            {
                "metric_id": "int64",
                "calc_scale": "float64",
                "calc_offset": "float64",
                "offline": "boolean",
            }
            | {
                c: "string"
                for c in METRIC_FIELDS
                if c not in {"metric_id", "calc_scale", "calc_offset", "offline"}
            }
        )
        target = config.metadata_metrics_parquet(system_id)
        df.to_parquet(target, index=False)
        return dg.MaterializeResult(
            metadata={
                "row_count": len(df),
                "units": ", ".join(sorted(df["units"].dropna().unique())),
                "path": dg.MetadataValue.path(str(target)),
            }
        )

    def _metrics_json() -> dict:
        return json.loads(config.metadata_json_copy(system_id).read_text())["Metrics"]

    @dg.asset_check(
        asset=metrics_key,
        name="row_count_matches_json",
        description="One flattened row per metric in the JSON copy.",
    )
    def row_count_matches_json() -> dg.AssetCheckResult:
        n_json = len(_metrics_json())
        n_rows = len(pd.read_parquet(config.metadata_metrics_parquet(system_id)))
        return dg.AssetCheckResult(
            passed=n_json == n_rows, metadata={"metrics_in_json": n_json, "rows": n_rows}
        )

    @dg.asset_check(
        asset=metrics_key,
        name="all_fields_present",
        description="Every metric in the JSON has every expected field.",
    )
    def all_fields_present() -> dg.AssetCheckResult:
        missing = {
            key: [f for f in METRIC_FIELDS if f not in m]
            for key, m in _metrics_json().items()
            if any(f not in m for f in METRIC_FIELDS)
        }
        return dg.AssetCheckResult(
            passed=not missing,
            metadata={"metrics_missing_fields": json.dumps(missing) if missing else "none"},
        )

    @dg.asset_check(
        asset=metrics_key,
        name="metric_ids_unique_and_match_keys",
        description="metric_id is unique, and equals the number at the end of its dictionary key.",
    )
    def metric_ids_unique_and_match_keys() -> dg.AssetCheckResult:
        df = pd.read_parquet(config.metadata_metrics_parquet(system_id))
        duplicates = int(df["metric_id"].duplicated().sum())
        mismatched = df[df["metric_key"].map(_metric_id_from_name) != df["metric_id"]]
        return dg.AssetCheckResult(
            passed=duplicates == 0 and mismatched.empty,
            metadata={
                "duplicate_metric_ids": duplicates,
                "keys_not_matching_id": ", ".join(mismatched["metric_key"]) or "none",
            },
        )

    return [
        metadata_json,
        metadata_metrics,
        row_count_matches_json,
        all_fields_present,
        metric_ids_unique_and_match_keys,
    ]


metadata_defs = [d for system_id in config.SYSTEM_IDS for d in _make_metadata_assets(system_id)]
