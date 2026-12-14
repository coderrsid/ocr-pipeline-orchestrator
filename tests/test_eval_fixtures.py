"""fixtures/eval/*.json (bench/gen_eval_fixtures.py) through POST /evaluate: metrics land in the expected ranges."""
import json
from pathlib import Path

import httpx
import pytest

from app.api.main import app

FIXTURES = sorted((Path(__file__).resolve().parents[1] / "fixtures" / "eval").glob("*.json"))


def test_fixtures_exist():
    assert len(FIXTURES) >= 2


@pytest.mark.parametrize("path", FIXTURES, ids=lambda p: p.stem)
async def test_fixture_within_expected_ranges(path):
    fx = json.loads(path.read_text())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.post("/evaluate", json={"predicted": fx["predicted"], "ground_truth": fx["ground_truth"]})
    assert r.status_code == 200, r.text
    got = r.json()
    for name, (lo, hi) in fx["expected_ranges"].items():
        v = got
        for part in name.split("."):
            v = v[part]
        assert lo <= v <= hi, f"{name}={v} outside [{lo}, {hi}]"
