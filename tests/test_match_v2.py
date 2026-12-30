from typing import Any
from unittest import mock

import pytest
import pytest_asyncio
from orjson import dumps
from structlog.testing import capture_logs

import yente.data
import yente.routers.match.v2
import yente.search.indexed_catalog
from yente import settings
from yente.data.dataset import Dataset
from yente.data.manifest import Catalog, Manifest
from yente.data.match_v2 import EntityMatchQuery
from yente.provider import SearchProvider
from yente.routers.match.v2 import (
    MATCH_EXAMPLES,
    check_matcher_options,
    check_query_entity,
    get_matcher_algorithm,
    parse_dataset_query,
)
from yente.search.indexed_catalog import IndexedCatalog
from yente.search.indexer import update_index
from yente.search.scope_snapshot import get_snapshots

from .conftest import build_index_alias_name_for_fixture, client, patch_yente_catalog

# Two datasets with distinct tags, and a `default` collection containing both,
# so that dataset queries can select either, both or neither.
NAME = "Jane Fixture Example"
ADDRESS = "No. 53 Monivong Boulevard, Phnom Penh"
DATASET_ENTITIES: dict[str, list[dict[str, Any]]] = {
    "alpha": [
        {
            "id": "alpha-person",
            "schema": "Person",
            "referents": ["alpha-old-id"],
            "properties": {
                "name": [NAME],
                "birthDate": ["1970-05-01"],
                "topics": ["sanction"],
            },
        },
        {
            "id": "alpha-company",
            "schema": "Company",
            "properties": {"name": [NAME]},
        },
        {
            "id": "alpha-hotel",
            "schema": "Organization",
            "properties": {"name": ["Phnom Penh Hotel"], "address": [ADDRESS]},
        },
    ],
    "beta": [
        {
            "id": "beta-person",
            "schema": "Person",
            "properties": {
                "name": [NAME],
                "birthDate": ["1970-05-01"],
                "topics": ["role.pep"],
            },
        },
    ],
}
LAST_CHANGE = "2026-01-01T00:00:00"
QUERY_PERSON = {"schema": "Person", "properties": {"name": [NAME]}}


@pytest_asyncio.fixture
async def match_v2_dataset(tmp_path, monkeypatch):
    datasets: list[dict[str, Any]] = []
    tags = {"alpha": ["list.sanction"], "beta": ["list.pep"]}
    for name, entities in DATASET_ENTITIES.items():
        path = tmp_path / f"{name}.ftm.json"
        path.write_bytes(
            b"\n".join(
                dumps({**e, "datasets": [name], "last_change": LAST_CHANGE})
                for e in entities
            )
        )
        datasets.append(
            {
                "name": name,
                "title": name.title(),
                "tags": tags[name],
                "entities_url": path.as_uri(),
                "load": True,
                "version": "1",
            }
        )
    datasets.append(
        {"name": "default", "title": "Default", "children": list(DATASET_ENTITIES)}
    )
    monkeypatch.setattr(
        settings, "ENTITY_INDEX", build_index_alias_name_for_fixture("match_v2")
    )
    manifest = Manifest.model_validate({"datasets": datasets})
    async with patch_yente_catalog(manifest):
        await update_index()
        yield


def post(body: dict[str, Any]) -> Any:
    return client.post("/v2/match", json=body)


def result_ids(body: dict[str, Any]) -> list[str]:
    resp = post(body)
    assert resp.status_code == 200, resp.text
    return [r["id"] for r in resp.json()["results"]]


@pytest.mark.usefixtures("match_v2_dataset")
def test_match():
    body = {"query": QUERY_PERSON, "filters": {"datasets": ["alpha"]}}
    resp = post(body)
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert set(data.keys()) == {"query", "results", "total", "warnings", "searched"}
    assert data["warnings"] == []
    assert [r["id"] for r in data["results"]] == ["alpha-person"]
    assert "match" not in data["results"][0]
    assert data["total"] == {"value": 1, "relation": "eq"}
    assert data["searched"] == [{"name": "alpha", "version": "1"}]


@pytest.mark.usefixtures("match_v2_dataset")
def test_searched_lists_scopes_and_manifest_collections():
    """default is a manifest collection without a version."""
    resp = post({"query": QUERY_PERSON})
    assert resp.status_code == 200, resp.text
    assert resp.json()["searched"] == [
        {"name": "alpha", "version": "1"},
        {"name": "beta", "version": "1"},
        {"name": "default", "version": None},
    ]


@pytest.mark.usefixtures("match_v2_dataset")
def test_searched_without_matches():
    query = {**QUERY_PERSON, "properties": {"name": ["Nobody Matches This"]}}
    resp = post({"query": query, "filters": {"datasets": "beta"}})
    assert resp.status_code == 200, resp.text
    assert resp.json()["results"] == []
    assert resp.json()["searched"] == [{"name": "beta", "version": "1"}]


@pytest.mark.usefixtures("match_v2_dataset")
def test_matcher_config():
    body = {
        "query": QUERY_PERSON,
        "matcher": {"name": "logic-v2", "config": {"nm_number_mismatch": 0.4}},
    }
    with mock.patch(
        "nomenklatura.matching.logic_v2.model.LogicV2.compare"
    ) as mock_compare:
        mock_compare.return_value = mock.MagicMock()
        mock_compare.return_value.score = 0.8
        mock_compare.return_value.explanations = {}
        resp = post(body)
        assert mock_compare.called
        _, call_kwargs = mock_compare.call_args
        assert call_kwargs["config"].config.get("nm_number_mismatch") == 0.4
    assert resp.status_code == 200, resp.text

    body["matcher"] = {"name": "logic-v2", "config": {"invalid_option": 0.4}}
    resp = post(body)
    assert resp.status_code == 422
    assert resp.json()["detail"] == [
        {
            "type": "unknown_config",
            "loc": ["body", "matcher", "config", "invalid_option"],
            "msg": "Unknown configuration parameter for logic-v2: 'invalid_option'",
            "input": 0.4,
        }
    ]


@pytest.mark.usefixtures("match_v2_dataset")
def test_matcher_weights():
    # address_match has a default weight of zero, so an address alone only
    # produces a match when the request gives it a weight.
    query = {"schema": "Organization", "properties": {"address": [ADDRESS]}}
    assert result_ids({"query": query}) == []
    body = {"query": query, "matcher": {"weights": {"address_match": 1.0}}}
    assert result_ids(body) == ["alpha-hotel"]


@pytest.mark.usefixtures("match_v2_dataset")
def test_unknown_weight():
    body = {
        "query": QUERY_PERSON,
        "matcher": {"name": "logic-v2", "weights": {"address_match": 0.2, "nope": 1}},
    }
    resp = post(body)
    assert resp.status_code == 422
    assert resp.json()["detail"] == [
        {
            "type": "unknown_weight",
            "loc": ["body", "matcher", "weights", "nope"],
            "msg": "Unknown feature for logic-v2: 'nope'",
            "input": 1,
        }
    ]


@pytest.mark.usefixtures("match_v2_dataset")
def test_unknown_algorithm():
    resp = post({"query": QUERY_PERSON, "matcher": {"name": "nope"}})
    assert resp.status_code == 422
    assert resp.json()["detail"] == [
        {
            "type": "unknown_algorithm",
            "loc": ["body", "matcher", "name"],
            "msg": "Unknown algorithm: 'nope'",
            "input": "nope",
        }
    ]


@pytest.mark.usefixtures("match_v2_dataset")
def test_query_echo():
    # A single value is shorthand for a list, and numbers are read as strings.
    query = {
        "schema": "Person",
        "properties": {
            "name": NAME,
            "country": "Russia",
            "birthDate": [1970],
            "weight": [70.50],
        },
    }
    resp = post({"query": query})
    assert resp.status_code == 200, resp.text
    assert resp.json()["query"] == {
        "schema": "Person",
        "properties": {
            "name": [NAME],
            "country": ["ru"],
            "birthDate": ["1970"],
            "weight": ["70.5"],
        },
    }


def person(**properties: Any) -> dict[str, Any]:
    return {"schema": "Person", "properties": {"name": [NAME], **properties}}


@pytest.mark.parametrize(
    "query,locs",
    [
        pytest.param(
            {"schema": "Banana", "properties": {"name": [NAME]}},
            [["body", "query", "schema"]],
            id="unknown-schema",
        ),
        pytest.param(
            {"schema": "Ownership", "properties": {"role": ["owner"]}},
            [["body", "query", "schema"]],
            id="non-matchable-schema",
        ),
        pytest.param(
            {"schema": "LegalEntity", "properties": {"birthDate": ["1970-05-01"]}},
            [["body", "query", "properties", "birthDate"]],
            id="property-not-in-schema",
        ),
        pytest.param(
            person(barfDate=["1970-05-01"]),
            [["body", "query", "properties", "barfDate"]],
            id="unknown-property",
        ),
        pytest.param(
            person(birthDate=["1970-13-28"]),
            [["body", "query", "properties", "birthDate", 0]],
            id="invalid-date",
        ),
        pytest.param(
            person(
                barfDate=["x"], birthDate=["1970", "1970-02-30"], country=["Narnia"]
            ),
            [
                ["body", "query", "properties", "barfDate"],
                ["body", "query", "properties", "birthDate", 1],
                ["body", "query", "properties", "country", 0],
            ],
            id="all-errors-reported",
        ),
        pytest.param(
            person(birthDate=[None]),
            [["body", "query", "properties", "birthDate", 0]],
            id="null-value",
        ),
        pytest.param(
            person(birthDate=None),
            [["body", "query", "properties", "birthDate", 0]],
            id="null-property",
        ),
        pytest.param(
            person(birthDate=[" "]),
            [["body", "query", "properties", "birthDate", 0]],
            id="blank-value",
        ),
        pytest.param(
            person(birthDate=[]),
            [["body", "query", "properties", "birthDate"]],
            id="empty-list",
        ),
        pytest.param(
            person(birthDate=[{"year": 1970}]),
            [["body", "query", "properties", "birthDate", 0]],
            id="object-value",
        ),
        pytest.param(
            person(birthDate=[True]),
            [["body", "query", "properties", "birthDate", 0]],
            id="bool-value",
        ),
    ],
)
def test_query_entity_validation(query, locs):
    resp = post({"query": query})
    assert resp.status_code == 422, resp.text
    assert [error["loc"] for error in resp.json()["detail"]] == locs
    assert post({"query": query, "invalid_values": "reject"}).json() == resp.json()


@pytest.mark.usefixtures("match_v2_dataset")
def test_drop_invalid_values():
    query = person(birthDate=["1970-13-28", "1970-05-01"], country=["Narnia"])
    resp = post({"query": query, "invalid_values": "drop"})
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["warnings"] == [
        {
            "type": "invalid_value",
            "loc": ["body", "query", "properties", "birthDate", 0],
            "msg": "Invalid date value: '1970-13-28'",
            "input": "1970-13-28",
        },
        {
            "type": "invalid_value",
            "loc": ["body", "query", "properties", "country", 0],
            "msg": "Invalid country value: 'Narnia'",
            "input": "Narnia",
        },
    ]
    assert data["query"]["properties"] == {"name": [NAME], "birthDate": ["1970-05-01"]}
    assert sorted(r["id"] for r in data["results"]) == ["alpha-person", "beta-person"]


@pytest.mark.parametrize(
    "query,locs",
    [
        pytest.param(
            {"schema": "Banana", "properties": {"name": [NAME]}},
            [["body", "query", "schema"]],
            id="unknown-schema",
        ),
        pytest.param(
            person(barfDate=["1970"], birthDate=["1970-13-28"]),
            [
                ["body", "query", "properties", "barfDate"],
                ["body", "query", "properties", "birthDate", 0],
            ],
            id="unknown-property",
        ),
        pytest.param(
            {"schema": "Person", "properties": {"birthDate": ["x", "y"]}},
            [
                ["body", "query", "properties", "birthDate", 0],
                ["body", "query", "properties", "birthDate", 1],
            ],
            id="no-values-left",
        ),
        # Values that aren't strings or numbers are rejected before they're
        # checked against the property's type.
        pytest.param(
            person(birthDate=[None]),
            [["body", "query", "properties", "birthDate", 0]],
            id="null-value",
        ),
    ],
)
def test_drop_invalid_values_errors(query, locs):
    resp = post({"query": query, "invalid_values": "drop"})
    assert resp.status_code == 422, resp.text
    assert [error["loc"] for error in resp.json()["detail"]] == locs


def test_unknown_invalid_values_option():
    resp = post({"query": QUERY_PERSON, "invalid_values": "ignore"})
    assert resp.status_code == 422, resp.text
    [error] = resp.json()["detail"]
    assert error["loc"] == ["body", "invalid_values"]


@pytest.mark.parametrize(
    "body,loc",
    [
        pytest.param({"query": None}, ["body", "query"], id="no-query"),
        pytest.param(
            {"query": {"properties": {"name": [NAME]}}},
            ["body", "query", "schema"],
            id="no-schema",
        ),
        pytest.param(
            {"query": {"schema": "", "properties": {"name": [NAME]}}},
            ["body", "query", "schema"],
            id="empty-schema",
        ),
        pytest.param(
            {"query": {"schema": "Person"}},
            ["body", "query", "properties"],
            id="no-properties",
        ),
        pytest.param(
            {"query": {"schema": "Person", "properties": {}}},
            ["body", "query", "properties"],
            id="empty-properties",
        ),
        pytest.param(
            {"query": {**QUERY_PERSON, "id": "my-id"}},
            ["body", "query", "id"],
            id="query-id",
        ),
        pytest.param({"queries": {}}, ["body", "queries"], id="queries"),
        pytest.param(
            {"include_dataset": ["alpha"]}, ["body", "include_dataset"], id="toplevel"
        ),
        pytest.param(
            {"filters": {"exclude_dataset": ["alpha"]}},
            ["body", "filters", "exclude_dataset"],
            id="filters",
        ),
        pytest.param(
            {"matcher": {"weight": {}}}, ["body", "matcher", "weight"], id="matcher"
        ),
        pytest.param({"threshold": 70}, ["body", "threshold"], id="threshold-above"),
        pytest.param({"threshold": -0.1}, ["body", "threshold"], id="threshold-below"),
        pytest.param({"limit": 0}, ["body", "limit"], id="limit-zero"),
        pytest.param({"limit": -1}, ["body", "limit"], id="limit-negative"),
        pytest.param({"cutoff": 0.5}, ["body", "cutoff"], id="cutoff"),
        pytest.param(
            {"limit": settings.MAX_MATCHES + 1}, ["body", "limit"], id="limit"
        ),
        pytest.param(
            {"filters": {"exclude_entities": [f"id-{i}" for i in range(51)]}},
            ["body", "filters", "exclude_entities"],
            id="exclude-entities",
        ),
        pytest.param(
            {"filters": {"changed_since": "yesterday"}},
            ["body", "filters", "changed_since"],
            id="changed-since",
        ),
    ],
)
def test_request_validation(body, loc):
    resp = post({"query": QUERY_PERSON, **body})
    assert resp.status_code == 422, resp.text
    assert [error["loc"] for error in resp.json()["detail"]] == [loc]


def test_query_string_rejected():
    resp = client.post(
        "/v2/match", json={"query": QUERY_PERSON}, params={"threshold": 0.5}
    )
    assert resp.status_code == 422, resp.text
    assert [error["loc"] for error in resp.json()["detail"]] == [["query", "threshold"]]


@pytest.mark.parametrize(
    "datasets,detail",
    [
        pytest.param({"xor": ["alpha"]}, "Unknown operator: 'xor'", id="operator"),
        pytest.param([], "Empty array in query", id="empty-list"),
        pytest.param("alpha|", "Expected identifier", id="string-syntax"),
        pytest.param("", "Empty query string", id="string-empty"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_malformed_dataset_query(datasets, detail):
    resp = post({"query": QUERY_PERSON, "filters": {"datasets": datasets}})
    assert resp.status_code == 422
    [error] = resp.json()["detail"]
    assert error["type"] == "invalid_dataset_query"
    assert error["loc"] == ["body", "filters", "datasets"]
    assert detail in error["msg"]
    assert error["input"] == datasets


@pytest.mark.parametrize(
    "datasets",
    [
        pytest.param(["alpha", "nope"], id="structured"),
        pytest.param("alpha|nope", id="string"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_unknown_dataset(datasets):
    resp = post({"query": QUERY_PERSON, "filters": {"datasets": datasets}})
    assert resp.status_code == 422, resp.text
    [error] = resp.json()["detail"]
    assert error["loc"] == ["body", "filters", "datasets"]
    assert error["msg"] == "Unknown dataset: 'nope'"


# We don't have to test the query language exhaustively. Just that the logic is invoked.
@pytest.mark.parametrize(
    "filters,expected",
    [
        pytest.param({}, ["alpha-person", "beta-person"], id="default"),
        pytest.param(
            {"datasets": {"or": ["beta", "#list.sanction"]}},
            ["alpha-person", "beta-person"],
            id="dataset",
        ),
        pytest.param({"datasets": ["#list.pep"]}, ["beta-person"], id="tag"),
        pytest.param({"datasets": "default -#list.pep"}, ["alpha-person"], id="string"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_dataset_scope(filters, expected):
    assert sorted(result_ids({"query": QUERY_PERSON, "filters": filters})) == expected


# An available catalog refreshed after the fixture was indexed: alpha was
# removed, beta's tags changed, gamma was added, and the manifest collection
# default contains beta and gamma.
REFRESHED_MANIFEST = Manifest.model_validate(
    {
        "datasets": [
            {"name": "beta", "tags": ["list.sanction"]},
            {"name": "gamma", "tags": ["list.sanction"]},
            {"name": "default", "children": ["beta", "gamma"]},
        ]
    }
)


def refreshed_catalog() -> Catalog:
    catalog = Catalog(Dataset, {"datasets": REFRESHED_MANIFEST.datasets})
    catalog.manifest = REFRESHED_MANIFEST
    return catalog


@pytest.mark.parametrize(
    "filters,expected",
    [
        pytest.param({"datasets": ["alpha"]}, ["alpha-person"], id="removed"),
        pytest.param({"datasets": ["#list.sanction"]}, ["alpha-person"], id="tag"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_dataset_query_uses_indexed_catalog(monkeypatch, filters, expected):
    monkeypatch.setattr(yente.data, "_available_catalog", refreshed_catalog())
    body = {"query": QUERY_PERSON, "filters": filters}
    assert sorted(result_ids(body)) == expected


@pytest.mark.parametrize(
    "datasets",
    [
        pytest.param("default", id="collection"),
        pytest.param({"not": "default"}, id="collection-in-not"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_collection_with_dataset_not_indexed_yet(monkeypatch, datasets):
    """default contains gamma, which isn't indexed."""
    monkeypatch.setattr(yente.data, "_available_catalog", refreshed_catalog())
    resp = post({"query": QUERY_PERSON, "filters": {"datasets": datasets}})
    assert resp.status_code == 503
    assert resp.json()["detail"] == "Datasets are not indexed yet: gamma"
    assert "searched" not in resp.json()


@pytest.mark.usefixtures("match_v2_dataset")
def test_default_collection_with_dataset_not_indexed_yet(monkeypatch):
    monkeypatch.setattr(yente.data, "_available_catalog", refreshed_catalog())
    monkeypatch.setattr(settings, "DEFAULT_DATASET", "default")
    resp = post({"query": QUERY_PERSON})
    assert resp.status_code == 503


@pytest.mark.usefixtures("match_v2_dataset")
def test_dataset_query_of_dataset_not_loaded(monkeypatch):
    """gamma has no entities to index, so the manifest doesn't load it."""
    monkeypatch.setattr(yente.data, "_available_catalog", refreshed_catalog())
    resp = post({"query": QUERY_PERSON, "filters": {"datasets": ["gamma"]}})
    assert resp.status_code == 422
    [error] = resp.json()["detail"]
    assert error["msg"] == "Unknown dataset: 'gamma'"


@pytest_asyncio.fixture
async def match_v2_without_snapshots(match_v2_dataset, search_provider: SearchProvider):
    """The fixture's indexes, as if built before scope snapshots were written.
    The snapshots are restored afterwards, since the indexes are reused."""
    indices = await search_provider.get_alias_indices(settings.ENTITY_INDEX)
    snapshots = await get_snapshots(search_provider, indices)
    assert set(snapshots) == set(indices)
    for index in indices:
        await search_provider.set_index_metadata(index, {})
    yield
    for index, snapshot in snapshots.items():
        await search_provider.set_index_metadata(index, snapshot.to_metadata())


@pytest.mark.usefixtures("match_v2_without_snapshots")
def test_dataset_query_without_snapshots():
    with capture_logs() as logs:
        resp = post({"query": QUERY_PERSON, "filters": {"datasets": ["alpha"]}})
    assert resp.status_code == 503
    assert resp.json()["detail"].startswith("Index has no scope snapshot: ")
    [error] = [log for log in logs if log["log_level"] == "error"]
    assert error["event"].startswith("App error 503: Index has no scope snapshot")


@pytest_asyncio.fixture
async def outdated_indexed_catalog(
    match_v2_dataset, monkeypatch, search_provider: SearchProvider
):
    """An indexed catalog built before beta's index joined the alias."""
    indices = await search_provider.get_alias_indices(settings.ENTITY_INDEX)
    [alpha_index] = [index for index in indices if "-alpha-" in index]
    snapshot = (await get_snapshots(search_provider, [alpha_index]))[alpha_index]
    available = await yente.data.get_available_catalog()
    outdated = IndexedCatalog((alpha_index,), available, [snapshot])
    monkeypatch.setattr(yente.search.indexed_catalog, "_indexed_catalog", outdated)
    yield outdated


@pytest.mark.usefixtures("outdated_indexed_catalog")
def test_missing_dataset_rebuilds_catalog_when_alias_changed():
    with capture_logs() as logs:
        ids = result_ids({"query": QUERY_PERSON, "filters": {"datasets": "beta"}})
    assert ids == ["beta-person"]
    events = [log["event"] for log in logs]
    assert "Search ran against indexes not in the indexed catalog" not in events


@pytest.mark.usefixtures("outdated_indexed_catalog")
def test_collection_not_indexed_yet_rebuilds_catalog_when_alias_changed():
    with capture_logs() as logs:
        ids = result_ids({"query": QUERY_PERSON, "filters": {"datasets": "default"}})
    assert sorted(ids) == ["alpha-person", "beta-person"]
    events = [log["event"] for log in logs]
    assert "Search ran against indexes not in the indexed catalog" not in events


@pytest.mark.usefixtures("match_v2_dataset")
def test_missing_dataset_keeps_catalog_when_alias_unchanged():
    assert post({"query": QUERY_PERSON}).status_code == 200
    built = yente.search.indexed_catalog._indexed_catalog
    resp = post({"query": QUERY_PERSON, "filters": {"datasets": "nope"}})
    assert resp.status_code == 422
    assert yente.search.indexed_catalog._indexed_catalog is built


@pytest.mark.usefixtures("outdated_indexed_catalog")
def test_search_repeated_when_index_joined_alias():
    with capture_logs() as logs:
        ids = result_ids({"query": QUERY_PERSON, "filters": {"datasets": "alpha"}})
    assert ids == ["alpha-person"]
    events = [log["event"] for log in logs]
    assert events.count("Search ran against indexes not in the indexed catalog") == 1


def test_request_fails_while_indexes_keep_changing(
    outdated_indexed_catalog: IndexedCatalog, monkeypatch
):
    async def get_outdated(*args: Any) -> IndexedCatalog:
        return outdated_indexed_catalog

    monkeypatch.setattr(yente.routers.match.v2, "get_indexed_catalog", get_outdated)
    with capture_logs() as logs:
        resp = post({"query": QUERY_PERSON, "filters": {"datasets": "alpha"}})
    assert resp.status_code == 503
    assert resp.json()["detail"] == "The indexes changed while the request was served."
    events = [log["event"] for log in logs]
    assert events.count("Search ran against indexes not in the indexed catalog") == 2


@pytest_asyncio.fixture
async def indexed_catalog_with_removed_index(
    match_v2_dataset, monkeypatch, search_provider: SearchProvider
):
    """An indexed catalog built while an index, since removed, was behind the
    alias."""
    indices = await search_provider.get_alias_indices(settings.ENTITY_INDEX)
    snapshots = list((await get_snapshots(search_provider, indices)).values())
    assert len(snapshots) == len(indices)
    available = await yente.data.get_available_catalog()
    removed = f"{settings.ENTITY_INDEX}-removed-022a041103-1"
    built = IndexedCatalog(tuple(sorted([*indices, removed])), available, snapshots)
    monkeypatch.setattr(yente.search.indexed_catalog, "_indexed_catalog", built)
    yield


@pytest.mark.usefixtures("indexed_catalog_with_removed_index")
def test_search_not_repeated_for_removed_index():
    with capture_logs() as logs:
        ids = result_ids({"query": QUERY_PERSON, "filters": {"datasets": "default"}})
    assert sorted(ids) == ["alpha-person", "beta-person"]
    events = [log["event"] for log in logs]
    assert "Search ran against indexes not in the indexed catalog" not in events


@pytest.mark.parametrize(
    "filters,expected",
    [
        pytest.param({}, ["alpha-person"], id="default-dataset"),
        pytest.param({"datasets": ["beta"]}, ["beta-person"], id="request-datasets"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_default_dataset(monkeypatch, filters, expected):
    monkeypatch.setattr(settings, "DEFAULT_DATASET", "alpha")
    assert result_ids({"query": QUERY_PERSON, "filters": filters}) == expected


@pytest.mark.usefixtures("match_v2_dataset")
def test_unknown_default_dataset(monkeypatch):
    monkeypatch.setattr(settings, "DEFAULT_DATASET", "nope")
    resp = post({"query": QUERY_PERSON})
    assert resp.status_code == 422, resp.text


@pytest.mark.usefixtures("match_v2_dataset")
def test_exclude_entities():
    filters: dict[str, Any] = {"datasets": ["alpha"]}
    assert result_ids({"query": QUERY_PERSON, "filters": filters}) == ["alpha-person"]
    for excluded in ["alpha-person", "alpha-old-id"]:
        filters["exclude_entities"] = [excluded]
        assert result_ids({"query": QUERY_PERSON, "filters": filters}) == []


@pytest.mark.usefixtures("match_v2_dataset")
def test_topics():
    body = {"query": QUERY_PERSON, "filters": {"topics": ["role.pep"]}}
    assert result_ids(body) == ["beta-person"]


@pytest.mark.usefixtures("match_v2_dataset")
def test_exclude_schemata():
    query = {"schema": "LegalEntity", "properties": {"name": [NAME]}}
    filters: dict[str, Any] = {"datasets": ["alpha"]}
    ids = result_ids({"query": query, "filters": filters})
    assert sorted(ids) == ["alpha-company", "alpha-person"]
    filters["exclude_schemata"] = ["Company"]
    assert result_ids({"query": query, "filters": filters}) == ["alpha-person"]


@pytest.mark.parametrize(
    "changed_since,expected",
    [
        pytest.param("2025-06-01", ["alpha-person", "beta-person"], id="before"),
        pytest.param("2026-06-01", [], id="after"),
    ],
)
@pytest.mark.usefixtures("match_v2_dataset")
def test_changed_since(changed_since, expected):
    body = {"query": QUERY_PERSON, "filters": {"changed_since": changed_since}}
    assert sorted(result_ids(body)) == expected


@pytest.mark.usefixtures("match_v2_dataset")
def test_threshold():
    # The details of the threshold are tested against score_results. This
    # checks that the request's threshold reaches it, and that only matches
    # are returned.
    # The birth date doesn't match, so the result scores below the default threshold.
    query = {
        "schema": "Person",
        "properties": {"name": [NAME], "birthDate": ["1980-01-01"]},
    }
    body: dict[str, Any] = {"query": query, "filters": {"datasets": ["alpha"]}}
    assert result_ids(body) == []

    resp = post({**body, "threshold": 0.5})
    assert resp.status_code == 200, resp.text
    [result] = resp.json()["results"]

    # A result scoring exactly the threshold is a match, and is returned.
    assert result_ids({**body, "threshold": result["score"]}) == ["alpha-person"]


@pytest.mark.usefixtures("match_v2_dataset")
def test_metric_attributes():
    import yente.routers.match as match_router

    with mock.patch.object(
        match_router, "search_entities", wraps=match_router.search_entities
    ) as spy:
        resp = post({"query": QUERY_PERSON})
        assert resp.status_code == 200, resp.text
        assert spy.call_args.kwargs["metric_attributes"] == {"endpoint": "match_v2"}

        resp = client.post("/match/default", json={"queries": {"q": QUERY_PERSON}})
        assert resp.status_code == 200, resp.text
        assert spy.call_args.kwargs["metric_attributes"] == {"endpoint": "match"}


@pytest.mark.parametrize("name", list(MATCH_EXAMPLES))
def test_match_examples(name):
    # The examples work against any index, so check them the way a request is
    # checked before it's run against one.
    match = EntityMatchQuery.model_validate(MATCH_EXAMPLES[name]["value"])
    _, warnings = check_query_entity(match.query, drop_invalid=False)
    assert warnings == []
    if match.filters.datasets is not None:
        parse_dataset_query(match.filters.datasets)
    algorithm = get_matcher_algorithm(match.matcher.name)
    check_matcher_options(algorithm, match.matcher)


@pytest.mark.usefixtures("match_v2_dataset")
def test_logged_fields():
    # The logged fields are listed in the endpoint's docstring.
    # Take care not to introduce logging that reveals personally
    # identifying information.
    with capture_logs() as logs:
        result_ids({"query": QUERY_PERSON, "filters": {"topics": ["role.pep"]}})
    [event] = [e for e in logs if e["event"] == "/v2/match"]
    assert event == {
        "event": "/v2/match",
        "log_level": "info",
        "action": "match",
        "schema": "Person",
        "results": 1,
        "threshold": settings.SCORE_THRESHOLD,
        "datasets": "default",
        "limit": settings.MATCH_PAGE,
        "algorithm_param": settings.DEFAULT_ALGORITHM,
        "invalid_values": "reject",
        "warnings": 0,
    }


@pytest_asyncio.fixture
async def ambiguous_indexed_catalog(
    match_v2_dataset, monkeypatch, search_provider: SearchProvider
):
    """An indexed catalog in which alpha is in the snapshots of two indexes."""
    indices = sorted(await search_provider.get_alias_indices(settings.ENTITY_INDEX))
    snapshots = await get_snapshots(search_provider, indices)
    [alpha_index] = [index for index in indices if "-alpha-" in index]
    [beta_index] = [index for index in indices if "-beta-" in index]
    alpha, beta = snapshots[alpha_index], snapshots[beta_index]
    datasets = [*beta.catalog["datasets"], *alpha.catalog["datasets"]]
    beta = beta.model_copy(update={"catalog": {"datasets": datasets}})
    available = await yente.data.get_available_catalog()
    ambiguous = IndexedCatalog(tuple(indices), available, [alpha, beta])
    monkeypatch.setattr(yente.search.indexed_catalog, "_indexed_catalog", ambiguous)


@pytest.mark.usefixtures("ambiguous_indexed_catalog")
def test_dataset_in_more_than_one_index():
    ids = result_ids({"query": QUERY_PERSON, "filters": {"datasets": "alpha"}})
    assert ids == ["alpha-person"]
