"""Paths and the registry of source files.

Everything lives under the git-ignored data/ folder (decision 13):
  data/solar_prize_winners/  source downloads from OEDI, never modified
  data/raw/                  landed Parquet and the metadata copy
  data/warehouse/            the DuckDB database shared by dbt and the Python assets
  data/dashboard/            small Parquet extracts of the marts, all the dashboard reads
"""

from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = REPO_ROOT / "data"
SOURCE_DIR = DATA_DIR / "solar_prize_winners"
RAW_DIR = DATA_DIR / "raw"
WAREHOUSE_PATH = DATA_DIR / "warehouse" / "solar_monitor.duckdb"
DASHBOARD_DIR = DATA_DIR / "dashboard"
DBT_PROJECT_DIR = REPO_ROOT / "dbt"

# Name of the timestamp column in every measurement CSV.
TIMESTAMP_COLUMN = "measured_on"


@dataclass(frozen=True)
class SourceFile:
    """One measurement CSV. `source` matches the `source` column of the dbt `sources` seed."""

    system_id: int
    source: str
    csv_name: str

    @property
    def table_name(self) -> str:
        # Also the dbt source table name, so the Dagster asset key and dbt line up.
        return f"{self.system_id}_{self.source}"

    @property
    def csv_path(self) -> Path:
        return SOURCE_DIR / self.csv_name

    @property
    def parquet_path(self) -> Path:
        return RAW_DIR / f"{self.table_name}.parquet"


SYSTEM_IDS = [2107, 9068]

SOURCE_FILES = [
    SourceFile(2107, "electrical", "2107_electrical_data_2024.csv"),
    SourceFile(2107, "environment", "2107_environment_data_2024.csv"),
    SourceFile(2107, "irradiance", "2107_irradiance_data_2024.csv"),
    SourceFile(2107, "meter_15m", "2107_meter_15m_data_2024.csv"),
    # 9068 also publishes an acvolt_curr file; nothing downstream uses it.
    SourceFile(9068, "ac_power", "9068_ac_power_data_20240101_20250430.csv"),
    SourceFile(9068, "dc_combiner", "9068_dc_combiner_data_20240101_20250430.csv"),
    SourceFile(9068, "environment", "9068_environment_data_20240101_20250430.csv"),
    SourceFile(9068, "irradiance", "9068_irradiance_data_20240101_20250430.csv"),
    SourceFile(9068, "meter", "9068_meter_data_20240101_20250430.csv"),
    SourceFile(9068, "tracker", "9068_tracker_data_20240101_20250430.csv"),
]


def metadata_json_source(system_id: int) -> Path:
    return SOURCE_DIR / f"{system_id}_system_metadata.json"


def metadata_json_copy(system_id: int) -> Path:
    return RAW_DIR / f"{system_id}_metadata.json"


def metadata_metrics_parquet(system_id: int) -> Path:
    return RAW_DIR / f"{system_id}_metadata_metrics.parquet"
