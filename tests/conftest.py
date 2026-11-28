import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))


@pytest.fixture
def clean_raw():
    """A raw CSV row (as strings) that should pass validation untouched."""
    return {
        "shipment_id": "SHP000001",
        "customer_id": "CUST00125",
        "origin_city": "Dallas",
        "destination_city": "Chicago",
        "shipment_date": "2026-01-10",
        "expected_delivery_date": "2026-01-13",
        "actual_delivery_date": "2026-01-14",
        "shipment_status": "Delivered",
        "service_type": "Express",
        "package_weight_kg": "4.5",
        "shipping_cost": "24.99",
        "distance_miles": "925",
        "carrier": "Carrier A",
        "delay_reason": "Weather",
        "region": "Southwest",
        "warehouse_id": "WH016",
    }
