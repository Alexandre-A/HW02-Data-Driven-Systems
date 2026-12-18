import json

import pytest

from lakehouse.tenants import NAME, policy


def test_policy_reaches_public_and_own_zone_only():
    doc = json.dumps(policy("nike"))
    assert "tenant_id=nike" in doc and "raw/public/" in doc and "optimized/public/" in doc
    assert "tenant_id=adidas" not in doc
    put = next(s for s in policy("nike")["Statement"] if s["Action"] == ["s3:PutObject"])
    assert put["Resource"] == ["arn:aws:s3:::lake/raw/private/tenant_id=nike/*"]   # uploads into its own raw only


@pytest.mark.parametrize("name,ok", [("nike", True), ("adidas", True), ("a", False), ("Nike", False),
                                     ("puma-x", False), ("abcdefghijklmn", False)])
def test_tenant_names(name, ok):
    assert bool(NAME.match(name)) is ok
