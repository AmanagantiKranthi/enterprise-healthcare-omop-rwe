"""scripts/aws_price_list.py: flattening Price List API products, selecting usage types, rendering evidence."""

from __future__ import annotations

import importlib.util
import json
import sys

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def prices():
    spec = importlib.util.spec_from_file_location("aws_price_list", repo_root() / "scripts" / "aws_price_list.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aws_price_list"] = module      # dataclasses look the module up while the class is created
    spec.loader.exec_module(module)
    return module


def product(usage_type: str, usd: str, *, begin: str = "0", end: str = "Inf") -> str:
    return json.dumps({
        "product": {"sku": "SKU1", "attributes": {"usagetype": usage_type, "operation": "Op"}},
        "terms": {"OnDemand": {"SKU1.T": {"effectiveDate": "2026-11-01T00:00:00Z", "priceDimensions": {
            "SKU1.T.D": {"description": "a | b", "unit": "Hour", "pricePerUnit": {"USD": usd},
                         "beginRange": begin, "endRange": end}}}}},
    })


def test_flatten_one_dimension(prices):
    rows = prices.flatten(product("APS3-ETL-DPU-Hour", "0.4400000000"), "AWSGlue")
    assert len(rows) == 1
    r = rows[0]
    assert (r.usage_type, r.unit, r.usd, r.effective_date, r.sku) == ("APS3-ETL-DPU-Hour", "Hour", "0.4400000000",
                                                                       "2026-11-01", "SKU1")


def test_flatten_without_on_demand_terms(prices):
    item = json.loads(product("X", "1"))
    item["terms"] = {"Reserved": {}}
    assert prices.flatten(json.dumps(item), "S") == []


def test_selected_matches_case_insensitive_and_sorts(prices):
    rows = (prices.flatten(product("APS3-Serverless-RPU-Hour", "0.5"), "AmazonRedshift")
            + prices.flatten(product("APS3-Node:ra3.xlplus", "1.2"), "AmazonRedshift")
            + prices.flatten(product("aps3-rms:serverless", "0.024"), "AmazonRedshift"))
    kept = prices.selected(rows, ("Serverless", "RMS"))
    assert [r.usage_type for r in kept] == ["APS3-Serverless-RPU-Hour", "aps3-rms:serverless"]


def test_render_lists_every_service_and_escapes_pipes(prices):
    rows = prices.flatten(product("APS3-ETL-DPU-Hour", "0.44", begin="0", end="Inf"), "AWSGlue")
    text = prices.render("ap-south-1", "2026-12-05T10:00:00+00:00", {"AWSGlue": rows}, {"AWSGlue": 7})
    assert "| AWS Glue (`AWSGlue`) | 7 | 1 |" in text
    assert "| `APS3-ETL-DPU-Hour` | Op | a / b | Hour | 0.44 |  | 2026-11-01 |" in text
    assert text.count("No matching price dimension.") == len(prices.SERVICES) - 1
