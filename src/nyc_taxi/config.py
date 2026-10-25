"""Pipeline configuration: catalog names and table_config access."""
from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Optional

CATALOG = "nyc_taxi"
CONTROL = f"{CATALOG}.control"

SECRET_SCOPE = "nyc-taxi"
SECRET_KEY = "azure-sql"


def fq(name: str) -> str:
    """Fully qualify a 'schema.table' name with the project catalog."""
    return name if name.count(".") == 2 else f"{CATALOG}.{name}"


@dataclass(frozen=True)
class TableConfig:
    table_name: str
    source_schema: str
    source_table: str
    load_type: str                 # FULL | MERGE
    primary_key: str
    watermark_column: Optional[str]
    bronze_table: str
    silver_table: str

    @property
    def is_incremental(self) -> bool:
        return self.load_type == "MERGE" and self.watermark_column is not None

    def to_dict(self) -> dict:
        return asdict(self)


def load_table_configs(spark, active_only: bool = True) -> list[TableConfig]:
    """Read control.table_config into a list of TableConfig, ordered by table_name."""
    df = spark.table(f"{CONTROL}.table_config")
    if active_only:
        df = df.filter("active = true")

    configs = [
        TableConfig(
            table_name=r["table_name"],
            source_schema=r["source_schema"],
            source_table=r["source_table"],
            load_type=r["load_type"],
            primary_key=r["primary_key"],
            watermark_column=r["watermark_column"],
            bronze_table=r["bronze_table"],
            silver_table=r["silver_table"],
        )
        for r in df.orderBy("table_name").collect()
    ]

    bad = [c.table_name for c in configs if c.load_type not in ("FULL", "MERGE")]
    if bad:
        raise ValueError(f"Unknown load_type in table_config for: {bad}")
    return configs