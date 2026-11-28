"""Single source of truth for field names, allowed values and BigQuery schemas.

The BigQuery schemas live as JSON in ``pipelines/schemas`` so that the Beam
pipelines, Terraform (``file()``) and the tests all read the same definition.
"""

from __future__ import annotations

import json
from functools import cache
from pathlib import Path

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"

# Column order of the raw CSV files produced by scripts/generate_shipments.py
SHIPMENT_FIELDS: list[str] = [
    "shipment_id",
    "customer_id",
    "origin_city",
    "destination_city",
    "shipment_date",
    "expected_delivery_date",
    "actual_delivery_date",
    "shipment_status",
    "service_type",
    "package_weight_kg",
    "shipping_cost",
    "distance_miles",
    "carrier",
    "delay_reason",
    "region",
    "warehouse_id",
]

REQUIRED_SHIPMENT_FIELDS: list[str] = [
    "shipment_id",
    "customer_id",
    "origin_city",
    "destination_city",
    "shipment_date",
    "expected_delivery_date",
    "shipment_status",
    "service_type",
    "package_weight_kg",
    "shipping_cost",
    "distance_miles",
    "carrier",
    "region",
]

VALID_STATUSES = {"Delivered", "In Transit", "Out for Delivery", "Exception", "Returned", "Cancelled"}
VALID_SERVICE_TYPES = {"Ground", "Express", "Overnight", "Freight"}
VALID_CARRIERS = {"Carrier A", "Carrier B", "Carrier C", "Carrier D"}
VALID_REGIONS = {"Northeast", "Southeast", "Midwest", "Southwest", "West"}
VALID_DELAY_REASONS = {"Weather", "Mechanical", "Address Issue", "Capacity", "Sorting Error", "Customs"}

VALID_EVENT_TYPES = {
    "CREATED",
    "PICKED_UP",
    "ARRIVED_AT_FACILITY",
    "DEPARTED_FACILITY",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "EXCEPTION",
}

MAX_WEIGHT_KG = 5000.0
MAX_DISTANCE_MILES = 6000


@cache
def load_bq_fields(name: str) -> list[dict]:
    """Return the list of BigQuery field definitions for ``pipelines/schemas/<name>.json``."""
    with open(SCHEMA_DIR / f"{name}.json", encoding="utf-8") as fh:
        return json.load(fh)


def bq_schema(name: str) -> dict:
    """Schema in the ``{"fields": [...]}`` shape accepted by ``beam.io.WriteToBigQuery``.

    Beam expects legacy type names, so FLOAT64/INT64/BOOL are translated.
    """
    legacy = {"FLOAT64": "FLOAT", "INT64": "INTEGER", "BOOL": "BOOLEAN"}
    fields = []
    for f in load_bq_fields(name):
        fields.append(
            {
                "name": f["name"],
                "type": legacy.get(f["type"], f["type"]),
                "mode": f.get("mode", "NULLABLE"),
            }
        )
    return {"fields": fields}
