"""Synthetic operational data generator for MetricForge.

Generates realistic operational datasets (`orders`, `inventory_movements`,
`system_activity`) with injected anomalies (spikes and drops) and persists
them either to local staging files (Parquet + CSV) or to PostgreSQL.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

# Ensure project root is importable when executed directly as a script
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("metricforge.seed")

ENTITIES = [
    {
        "entity_id": "ENT-001",
        "entity_name": "North America Storefront",
        "entity_type": "ecommerce",
        "region": "NA",
        "segment": "B2C",
        "warehouse": "WH-US-EAST",
        "service_name": "checkout-api",
        "base_orders": 55,
        "avg_price": 120.0,
    },
    {
        "entity_id": "ENT-002",
        "entity_name": "EMEA Enterprise ERP",
        "entity_type": "erp",
        "region": "EMEA",
        "segment": "B2B",
        "warehouse": "WH-EU-CENTRAL",
        "service_name": "erp-sync-worker",
        "base_orders": 28,
        "avg_price": 340.0,
    },
    {
        "entity_id": "ENT-003",
        "entity_name": "APAC Marketplace",
        "entity_type": "ecommerce",
        "region": "APAC",
        "segment": "B2C",
        "warehouse": "WH-SG-01",
        "service_name": "catalog-gateway",
        "base_orders": 44,
        "avg_price": 95.0,
    },
    {
        "entity_id": "ENT-004",
        "entity_name": "LATAM Wholesale Hub",
        "entity_type": "erp",
        "region": "LATAM",
        "segment": "B2B",
        "warehouse": "WH-BR-SOUTH",
        "service_name": "invoicing-svc",
        "base_orders": 20,
        "avg_price": 260.0,
    },
    {
        "entity_id": "ENT-005",
        "entity_name": "Direct Mobile Channel",
        "entity_type": "mobile",
        "region": "NA",
        "segment": "B2C",
        "warehouse": "WH-US-WEST",
        "service_name": "mobile-edge-api",
        "base_orders": 38,
        "avg_price": 85.0,
    },
]

CATEGORIES = ["Electronics", "Industrial Parts", "Software Licenses", "Packaging", "Apparel"]
ORDER_STATUSES = [
    "completed",
    "completed",
    "completed",
    "completed",
    "pending",
    "cancelled",
    "refunded",
]


def generate_operational_datasets(
    days: int = 90,
    random_seed: int = 42,
    end_date: date | None = None,
) -> dict[str, pd.DataFrame]:
    """Generate synthetic orders, inventory_movements, and system_activity DataFrames."""
    rng = np.random.default_rng(random_seed)
    ref_end = end_date or date.today()
    start_date = ref_end - timedelta(days=days - 1)

    # Relative day offsets (from end_date) for deterministic injected anomalies
    spike_day_orders = ref_end - timedelta(days=5)
    drop_day_orders = ref_end - timedelta(days=12)
    spike_day_latency = ref_end - timedelta(days=3)
    drop_day_inventory = ref_end - timedelta(days=7)

    orders_rows: list[dict] = []
    inventory_rows: list[dict] = []
    activity_rows: list[dict] = []

    order_seq = 1
    movement_seq = 1
    event_seq = 1

    for day_offset in range(days):
        current_date = start_date + timedelta(days=day_offset)
        weekday = current_date.weekday()
        weekend_factor = 0.85 if weekday >= 5 else 1.05

        for entity in ENTITIES:
            eid = entity["entity_id"]

            # --- 1. Orders generation ---
            order_multiplier = 1.0
            price_multiplier = 1.0
            if current_date == spike_day_orders and eid in ("ENT-001", "ENT-003"):
                order_multiplier = 2.8  # Major promotional spike
                price_multiplier = 1.35
            elif current_date == drop_day_orders and eid in ("ENT-001", "ENT-002"):
                order_multiplier = 0.2  # Outage / payment gateway drop

            n_orders = max(
                1,
                int(rng.poisson(entity["base_orders"] * weekend_factor * order_multiplier)),
            )
            for _ in range(n_orders):
                qty = int(rng.integers(1, 6))
                unit_price = round(
                    float(
                        max(
                            10.0,
                            rng.normal(
                                entity["avg_price"] * price_multiplier, entity["avg_price"] * 0.12
                            ),
                        )
                    ),
                    2,
                )
                status = str(rng.choice(ORDER_STATUSES))
                ts = datetime.combine(
                    current_date,
                    datetime.min.time(),
                    tzinfo=timezone.utc,
                ) + timedelta(
                    hours=int(rng.integers(0, 24)),
                    minutes=int(rng.integers(0, 60)),
                    seconds=int(rng.integers(0, 60)),
                )
                orders_rows.append(
                    {
                        "order_id": f"ORD-{order_seq:07d}",
                        "entity_id": eid,
                        "entity_name": entity["entity_name"],
                        "entity_type": entity["entity_type"],
                        "region": entity["region"],
                        "segment": entity["segment"],
                        "order_date": current_date,
                        "updated_at": ts,
                        "status": status,
                        "category": str(rng.choice(CATEGORIES)),
                        "quantity": qty,
                        "unit_price": unit_price,
                        "total_amount": round(qty * unit_price, 2),
                    }
                )
                order_seq += 1

            # --- 2. Inventory movements generation ---
            n_movements = int(rng.integers(4, 10))
            for _ in range(n_movements):
                if current_date == drop_day_inventory and eid == "ENT-002":
                    m_type = "adjustment"
                    qty_delta = -int(rng.integers(180, 320))  # Sudden stock write-off
                else:
                    m_type = str(
                        rng.choice(["inbound", "outbound", "adjustment"], p=[0.45, 0.48, 0.07])
                    )
                    magnitude = int(rng.integers(5, 45))
                    if m_type == "inbound":
                        qty_delta = magnitude
                    elif m_type == "outbound":
                        qty_delta = -magnitude
                    else:
                        qty_delta = int(rng.choice([-1, 1])) * int(rng.integers(1, 10))

                ts = datetime.combine(
                    current_date,
                    datetime.min.time(),
                    tzinfo=timezone.utc,
                ) + timedelta(hours=int(rng.integers(0, 24)), minutes=int(rng.integers(0, 60)))
                inventory_rows.append(
                    {
                        "movement_id": f"MOV-{movement_seq:07d}",
                        "entity_id": eid,
                        "movement_date": current_date,
                        "updated_at": ts,
                        "warehouse": entity["warehouse"],
                        "movement_type": m_type,
                        "quantity_delta": qty_delta,
                        "unit_cost": round(float(rng.uniform(12.0, 95.0)), 2),
                    }
                )
                movement_seq += 1

            # --- 3. System activity telemetry generation ---
            n_events = 6
            for slot in range(n_events):
                req_count = int(rng.integers(400, 1200))
                if current_date == spike_day_latency and eid in ("ENT-001", "ENT-005"):
                    latency = round(float(rng.normal(780.0, 65.0)), 2)
                    err_rate = float(rng.uniform(0.14, 0.24))
                    status_code = int(rng.choice([500, 502, 504, 200], p=[0.4, 0.2, 0.2, 0.2]))
                else:
                    latency = round(float(max(18.0, rng.normal(85.0, 14.0))), 2)
                    err_rate = float(rng.uniform(0.002, 0.015))
                    status_code = 200 if rng.random() > err_rate else 500

                err_count = int(round(req_count * err_rate))
                ts = datetime.combine(
                    current_date,
                    datetime.min.time(),
                    tzinfo=timezone.utc,
                ) + timedelta(hours=slot * 4, minutes=int(rng.integers(0, 55)))
                activity_rows.append(
                    {
                        "event_id": f"EVT-{event_seq:07d}",
                        "entity_id": eid,
                        "event_date": current_date,
                        "event_timestamp": ts,
                        "service_name": entity["service_name"],
                        "status_code": status_code,
                        "latency_ms": latency,
                        "request_count": req_count,
                        "error_count": err_count,
                    }
                )
                event_seq += 1

    datasets = {
        "orders": pd.DataFrame(orders_rows),
        "inventory_movements": pd.DataFrame(inventory_rows),
        "system_activity": pd.DataFrame(activity_rows),
    }
    return datasets


def save_to_local_staging(datasets: dict[str, pd.DataFrame], staging_dir: Path) -> None:
    """Persist generated datasets to Parquet and CSV inside staging_dir."""
    staging_dir.mkdir(parents=True, exist_ok=True)
    for table_name, df in datasets.items():
        parquet_path = staging_dir / f"{table_name}.parquet"
        csv_path = staging_dir / f"{table_name}.csv"
        df.to_parquet(parquet_path, index=False)
        df.to_csv(csv_path, index=False)
        logger.info("Wrote %s rows to %s and %s", len(df), parquet_path, csv_path)


def save_to_postgres(datasets: dict[str, pd.DataFrame], postgres_dsn: str) -> None:
    """Persist generated datasets into PostgreSQL operational source tables."""
    from sqlalchemy import create_engine

    engine = create_engine(postgres_dsn)
    with engine.begin() as conn:
        for table_name, df in datasets.items():
            df.to_sql(table_name, con=conn, if_exists="replace", index=False)
            logger.info("Loaded %s rows into PostgreSQL table '%s'", len(df), table_name)


def seed(
    source: str | None = None,
    days: int | None = None,
    random_seed: int | None = None,
    settings: MetricForgeSettings | None = None,
) -> dict[str, int]:
    """Generate and persist synthetic operational datasets."""
    cfg = settings or get_settings()
    target_source = source or cfg.source_mode
    num_days = days if days is not None else cfg.seed_days
    seed_val = random_seed if random_seed is not None else cfg.random_seed

    logger.info(
        "Generating %d days of operational datasets (source=%s, seed=%d)...",
        num_days,
        target_source,
        seed_val,
    )
    datasets = generate_operational_datasets(days=num_days, random_seed=seed_val)

    if target_source == "local":
        save_to_local_staging(datasets, cfg.staging_dir)
    elif target_source == "postgres":
        save_to_postgres(datasets, cfg.postgres_dsn)
    else:
        raise ValueError(
            f"Unsupported source mode: {target_source!r}. Expected 'local' or 'postgres'."
        )

    counts = {name: len(df) for name, df in datasets.items()}
    logger.info("Seed completed successfully: %s", counts)
    return counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Seed synthetic operational datasets for MetricForge."
    )
    parser.add_argument(
        "--source",
        choices=["local", "postgres"],
        default=None,
        help="Destination for synthetic source data (default: METRICFORGE_SOURCE_MODE).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Number of historical days to generate (default: 90).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Deterministic random seed (default: 42).",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    seed(source=args.source, days=args.days, random_seed=args.seed)
