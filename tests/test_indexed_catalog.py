from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
import pytest_asyncio
import yaml
from followthemoney.exc import InvalidDatasetQuery

from yente.data.dataset import Dataset
from yente.data.manifest import Catalog, Manifest
from yente.exc import YenteConfigError
from yente.search.indexed_catalog import (
    AmbiguousDatasetsError,
    DatasetsNotIndexedError,
    IndexedCatalog,
    check_scopes_unchanged,
)
from yente.search.scope_snapshot import ScopeSnapshot
from yente.search.versions import build_index_name


def entities_url(name: str) -> str:
    return f"https://data.example.com/{name}/entities.ftm.json"


async def load_catalog(
    tmp_path: Path, sanctions_children: list[str], sanctions_version: str
) -> Catalog:
    """A manifest like the custom datasets example in the docs: the sanctions
    scope of a remote catalog that also has default, two datasets defined in
    the manifest at fixed versions, and the manifest collection full over all
    three."""
    leaves = [*sanctions_children, "ru_cbr_banks"]
    remote = {
        "datasets": [
            {"name": "default", "children": ["sanctions", "ru_cbr_banks"]},
            {
                "name": "sanctions",
                "children": sanctions_children,
                "version": sanctions_version,
            },
            *({"name": name, "tags": ["list.sanction"]} for name in leaves),
        ]
    }
    for ds in remote["datasets"]:
        ds["entities_url"] = entities_url(ds["name"])
    path = tmp_path / f"catalog-{'-'.join(sanctions_children)}.yml"
    path.write_text(yaml.safe_dump(remote))
    manifest = Manifest.model_validate(
        {
            "catalogs": [{"url": path.as_uri(), "scope": "sanctions"}],
            "datasets": [
                {
                    "name": "offshoreleaks",
                    "entities_url": entities_url("offshoreleaks"),
                    "version": "20261201000000",
                },
                {
                    "name": "blocklist",
                    "tags": ["list.internal"],
                    "entities_url": entities_url("blocklist"),
                    "version": "20261210093000",
                },
                {
                    "name": "full",
                    "children": ["offshoreleaks", "blocklist", "sanctions"],
                    "version": "3",
                },
            ],
        }
    )
    return await Catalog.load(manifest)


SCOPES = ["sanctions", "offshoreleaks", "blocklist"]


class Catalogs:
    def __init__(self, indexed: Catalog, available: Catalog):
        # As when the indexes were built.
        self.indexed = indexed
        # Refreshed since: gb_hmt was removed from sanctions and eu_fsf added.
        self.available = available

    def build(
        self, scopes: list[str] = SCOPES, extra: Sequence[ScopeSnapshot] = ()
    ) -> IndexedCatalog:
        snapshots = [
            ScopeSnapshot.from_dataset(f"idx-{scope}", self.indexed.require(scope))
            for scope in scopes
        ] + list(extra)
        indices = tuple(s.index for s in snapshots)
        return IndexedCatalog(indices, self.available, snapshots)


@pytest_asyncio.fixture
async def catalogs(tmp_path: Path) -> Catalogs:
    return Catalogs(
        await load_catalog(tmp_path, ["us_ofac", "gb_hmt"], "20261216120000"),
        await load_catalog(tmp_path, ["us_ofac", "eu_fsf"], "20261217060000"),
    )


@pytest.mark.parametrize(
    "query,expected",
    [
        pytest.param(
            "full",
            {
                "idx-sanctions": {"us_ofac", "gb_hmt"},
                "idx-offshoreleaks": {"offshoreleaks"},
                "idx-blocklist": {"blocklist"},
            },
            id="manifest-collection",
        ),
        pytest.param(
            "sanctions", {"idx-sanctions": {"us_ofac", "gb_hmt"}}, id="indexed-scope"
        ),
        pytest.param("gb_hmt", {"idx-sanctions": {"gb_hmt"}}, id="removed-since"),
        pytest.param(
            "#list.sanction", {"idx-sanctions": {"us_ofac", "gb_hmt"}}, id="tag"
        ),
        pytest.param(
            {"not": "sanctions"},
            {"idx-offshoreleaks": {"offshoreleaks"}, "idx-blocklist": {"blocklist"}},
            id="not",
        ),
        pytest.param(
            {"and": ["full", {"not": "#list.internal"}]},
            {
                "idx-sanctions": {"us_ofac", "gb_hmt"},
                "idx-offshoreleaks": {"offshoreleaks"},
            },
            id="and",
        ),
    ],
)
def test_resolve(catalogs: Catalogs, query, expected):
    assert catalogs.build().resolve(query) == expected


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("default", id="scope-not-loaded"),
        pytest.param("ru_cbr_banks", id="outside-loaded-scope"),
        pytest.param("nope", id="unknown"),
    ],
)
def test_not_queryable(catalogs: Catalogs, name):
    with pytest.raises(InvalidDatasetQuery, match=name):
        catalogs.build().resolve(["full", name])


def test_index_outside_manifest(catalogs: Catalogs):
    """An index whose scope the manifest no longer loads is still behind the
    alias, so its datasets can be queried until it's removed."""
    old = Catalog(Dataset, {"datasets": [{"name": "old_list"}]})
    snapshot = ScopeSnapshot.from_dataset("idx-old_list", old.require("old_list"))
    indexed = catalogs.build(extra=[snapshot])
    assert indexed.resolve("old_list") == {"idx-old_list": {"old_list"}}
    assert "idx-old_list" not in indexed.resolve("full")


@pytest.mark.parametrize(
    "query,names",
    [
        pytest.param("eu_fsf", {"eu_fsf"}, id="named"),
        pytest.param({"and": ["full", "eu_fsf"]}, {"eu_fsf"}, id="named-in-and"),
        pytest.param({"not": "eu_fsf"}, {"eu_fsf"}, id="named-in-not"),
    ],
)
def test_dataset_added_since_indexing(catalogs: Catalogs, query, names):
    with pytest.raises(DatasetsNotIndexedError) as exc:
        catalogs.build().resolve(query)
    assert exc.value.names == names


@pytest.mark.parametrize(
    "query,expected",
    [
        pytest.param("sanctions", {"us_ofac", "gb_hmt"}, id="collection"),
        pytest.param("#list.sanction", {"us_ofac", "gb_hmt"}, id="tag"),
    ],
)
def test_scope_served_as_indexed(catalogs: Catalogs, query, expected):
    """A dataset added to an indexed scope is only not indexed yet when it's
    named: the scope is served as it was indexed."""
    assert catalogs.build().resolve(query) == {"idx-sanctions": expected}


@pytest.mark.parametrize(
    "query,names",
    [
        pytest.param("sanctions", {"us_ofac", "eu_fsf"}, id="scope"),
        pytest.param("eu_fsf", {"eu_fsf"}, id="dataset"),
        pytest.param("#list.sanction", {"us_ofac", "eu_fsf"}, id="tag"),
        pytest.param(
            "full", {"us_ofac", "eu_fsf", "offshoreleaks"}, id="manifest-collection"
        ),
    ],
)
def test_scope_not_indexed(catalogs: Catalogs, query, names):
    with pytest.raises(DatasetsNotIndexedError) as exc:
        catalogs.build(["blocklist"]).resolve(query)
    assert exc.value.names == names


def test_only_scopes_a_query_needs(catalogs: Catalogs):
    indexed = catalogs.build(["blocklist"])
    assert indexed.resolve("blocklist") == {"idx-blocklist": {"blocklist"}}


def test_no_indexes(catalogs: Catalogs):
    indexed = catalogs.build([])
    assert indexed.awaits_indexing
    with pytest.raises(DatasetsNotIndexedError):
        indexed.resolve("full")
    with pytest.raises(InvalidDatasetQuery, match="nope"):
        indexed.resolve("nope")


def test_all_indexed(catalogs: Catalogs):
    """Indexed as the available catalog describes the scopes."""
    indexed = IndexedCatalog(
        tuple(f"idx-{scope}" for scope in SCOPES),
        catalogs.available,
        [
            ScopeSnapshot.from_dataset(
                f"idx-{scope}", catalogs.available.require(scope)
            )
            for scope in SCOPES
        ],
    )
    assert not indexed.awaits_indexing


def test_describes(catalogs: Catalogs):
    indexed = catalogs.build()
    assert indexed.describes({"idx-sanctions", "idx-blocklist"})
    assert not indexed.describes({"idx-sanctions", "idx-sanctions-new"})


def snapshot(index: str, scope: str, datasets: list[dict]) -> ScopeSnapshot:
    return ScopeSnapshot(
        index=index,
        scope=scope,
        created_at=datetime.now(UTC),
        catalog={"datasets": datasets},
    )


def overlapping(catalogs: Catalogs) -> IndexedCatalog:
    """The indexes of overlapping scopes, as if both default and sanctions
    were loaded, with sanctions indexed since gb_hmt was replaced by eu_fsf."""
    default = snapshot(
        "idx-default",
        "default",
        [
            {"name": "default", "children": ["sanctions", "interpol"]},
            {"name": "sanctions", "children": ["us_ofac", "gb_hmt"]},
            {"name": "us_ofac"},
            {"name": "gb_hmt"},
            {"name": "interpol"},
        ],
    )
    sanctions = snapshot(
        "idx-sanctions",
        "sanctions",
        [
            {"name": "sanctions", "children": ["us_ofac", "eu_fsf"]},
            {"name": "us_ofac"},
            {"name": "eu_fsf"},
        ],
    )
    indices = ("idx-default", "idx-sanctions")
    return IndexedCatalog(indices, catalogs.available, [default, sanctions])


@pytest.mark.parametrize(
    "query,ambiguous",
    [
        pytest.param("us_ofac", {"us_ofac"}, id="leaf-in-both"),
        pytest.param("gb_hmt", {"gb_hmt"}, id="under-collection-in-both"),
        pytest.param("eu_fsf", {"eu_fsf"}, id="under-other-definition"),
        pytest.param("default", {"us_ofac", "gb_hmt"}, id="collection-over-ambiguous"),
    ],
)
def test_datasets_in_more_than_one_index(catalogs: Catalogs, query, ambiguous):
    with pytest.raises(AmbiguousDatasetsError) as exc:
        overlapping(catalogs).resolve(query)
    assert exc.value.names == ambiguous


def test_datasets_in_one_index_beside_ambiguous_ones(catalogs: Catalogs):
    assert overlapping(catalogs).resolve("interpol") == {"idx-default": {"interpol"}}


def catalog_loading(*scopes: dict) -> Catalog:
    """A catalog loading each of the given datasets as a scope."""
    datasets = [
        {**ds, "entities_url": f"https://data.example.com/{ds['name']}.json"}
        for ds in scopes
    ]
    return Catalog(Dataset, {"datasets": [*datasets, {"name": "us_ofac"}]})


SANCTIONS = {"name": "sanctions", "children": ["us_ofac"], "load": True}
DEFAULT = {"name": "default", "children": ["sanctions"], "load": True}


def indexed_sanctions(catalog: Catalog) -> IndexedCatalog:
    sanctions = snapshot(
        "idx-sanctions",
        "sanctions",
        [{"name": "sanctions", "children": ["us_ofac"]}, {"name": "us_ofac"}],
    )
    return IndexedCatalog(("idx-sanctions",), catalog, [sanctions])


@pytest.mark.parametrize(
    "catalog",
    [
        pytest.param(catalog_loading(SANCTIONS), id="same-scope"),
        pytest.param(catalog_loading(), id="scope-dropped"),
        pytest.param(
            catalog_loading({"name": "other", "load": True}), id="other-scope"
        ),
    ],
)
def test_scopes_unchanged(catalog: Catalog):
    check_scopes_unchanged(indexed_sanctions(catalog), catalog)


def test_dataset_moving_scope_rejected():
    catalog = catalog_loading({**SANCTIONS, "load": False}, DEFAULT)
    with pytest.raises(YenteConfigError, match="indexed in the scope 'sanctions'"):
        check_scopes_unchanged(indexed_sanctions(catalog), catalog)


def test_dataset_moving_scope_from_index_without_snapshot():
    """Of an index without a snapshot, only its scope is known."""
    catalog = catalog_loading({**SANCTIONS, "load": False}, DEFAULT)
    index = build_index_name("sanctions", "20261217000000")
    indexed = IndexedCatalog((index,), catalog, [])
    with pytest.raises(YenteConfigError, match="indexed in the scope 'sanctions'"):
        check_scopes_unchanged(indexed, catalog)


def searched(indexed: IndexedCatalog, query) -> list[tuple[str, str | None]]:
    return indexed.searched(query, indexed.resolve(query))


def test_searched(catalogs: Catalogs):
    assert searched(catalogs.build(), "full") == [
        ("blocklist", "20261210093000"),
        ("full", "3"),
        ("offshoreleaks", "20261201000000"),
        ("sanctions", "20261216120000"),
    ]


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("us_ofac", id="dataset"),
        pytest.param(["us_ofac", "gb_hmt"], id="datasets"),
        pytest.param("#list.sanction", id="tag"),
    ],
)
def test_searched_lists_scope_not_datasets(catalogs: Catalogs, query):
    assert searched(catalogs.build(), query) == [("sanctions", "20261216120000")]


def test_searched_manifest_collection_only_when_named(catalogs: Catalogs):
    query = {"and": ["full", {"not": "#list.internal"}]}
    assert searched(catalogs.build(), query) == [
        ("full", "3"),
        ("offshoreleaks", "20261201000000"),
        ("sanctions", "20261216120000"),
    ]
    assert searched(catalogs.build(), "offshoreleaks") == [
        ("offshoreleaks", "20261201000000")
    ]


def test_searched_manifest_collection_without_version(catalogs: Catalogs):
    assert catalogs.available.manifest is not None
    for spec in catalogs.available.manifest.datasets:
        spec.pop("version", None)
    assert ("full", None) in searched(catalogs.build(), "full")
