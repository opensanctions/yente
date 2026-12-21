from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from yente.data.common import EntityExample
from yente.data.entity import Entity
from yente.data.match_v2 import EchoedQueryEntity, QueryEntity
from yente.provider import get_provider
from yente.routers.match import (
    default_query_hash,
    echo_example,
    get_query_hasher,
    safe_query_signature,
)
from yente.routers.match import v1 as match_v1


def test_default_hash_deterministic():
    ex1 = EntityExample(
        id="client-1",
        schema="Person",
        properties={"name": ["Jane Doe", "J. Doe"], "country": "us"},
    )
    ex2 = EntityExample(
        id="client-2",
        schema="Person",
        properties={"country": ["us"], "name": ["J. Doe", "Jane Doe"]},
    )
    assert default_query_hash(ex1) == default_query_hash(ex2)


def test_default_hash_differs_by_schema():
    ex1 = EntityExample(schema="Person", properties={"name": ["Jane Doe"]})
    ex2 = EntityExample(schema="Company", properties={"name": ["Jane Doe"]})
    assert default_query_hash(ex1) != default_query_hash(ex2)


def test_unhashable_returns_none():
    ex = EntityExample(schema="Person", properties={"name": ["Jane Doe"]})

    def broken(_: EntityExample) -> str | None:
        raise ValueError("cannot hash")

    assert safe_query_signature(broken, ex) is None


def test_echo_example_signature():
    ex = EntityExample(id="q1", schema="Person", properties={"name": ["Jane Doe"]})
    entity = Entity.from_dict(
        {"id": "internal", "schema": "Person", "properties": {"name": ["Jane Doe"]}}
    )
    echoed = echo_example(ex, entity, signature="saas-v2-abc123")
    assert echoed.id == "q1"
    assert echoed.signature == "saas-v2-abc123"


def test_v2_echo_signature():
    with pytest.raises(ValidationError):
        QueryEntity(
            schema="Person",
            properties={"name": ["Jane Doe"]},
            signature="invalid",  # type: ignore[call-arg]
        )

    echoed = EchoedQueryEntity(
        schema="Person",
        properties={"name": ["Jane Doe"]},
        signature="saas-v2-abc123",
    )
    assert echoed.signature == "saas-v2-abc123"


def test_v1_batch_override_and_fallback():
    def saas_hasher(example: EntityExample) -> str | None:
        if example.id == "bad":
            raise ValueError("cannot hash")
        return f"saas-v2:{example.schema_}"

    app = FastAPI()
    app.include_router(match_v1.router)
    app.dependency_overrides[get_provider] = lambda: None
    app.dependency_overrides[get_query_hasher] = lambda: saas_hasher

    fake_ds = SimpleNamespace(name="default", dataset_names=["default"])
    with (
        patch(
            "yente.routers.match.v1.get_dataset", new=AsyncMock(return_value=fake_ds)
        ),
        patch(
            "yente.routers.match.v1.score_candidates",
            new=AsyncMock(return_value=(0, [])),
        ),
    ):
        resp = TestClient(app).post(
            "/match/default",
            json={
                "queries": {
                    "q1": {
                        "id": "ok",
                        "schema": "Person",
                        "properties": {"name": ["Jane Doe"]},
                    },
                    "q2": {
                        "id": "bad",
                        "schema": "Person",
                        "properties": {"name": ["John Doe"]},
                    },
                }
            },
        )

    assert resp.status_code == 200
    body = resp.json()
    assert body["responses"]["q1"]["query"]["signature"] == "saas-v2:Person"
    assert body["responses"]["q2"]["query"]["signature"] is None
