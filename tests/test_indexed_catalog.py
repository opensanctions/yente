from collections.abc import Sequence
from pathlib import Path

import pytest
import pytest_asyncio
import yaml
from followthemoney.exc import InvalidDatasetQuery

from yente.data.dataset import Dataset
from yente.data.manifest import Catalog, Manifest
from yente.search.indexed_catalog import IndexedCatalog
from yente.search.scope_snapshot import ScopeSnapshot


async def load_catalog(tmp_path: Path, sanctions_children: list[str]) -> Catalog:
    """A manifest like the custom datasets example in the docs: the sanctions
    scope of a remote catalog that also has default, two datasets defined in
    the manifest, and the manifest collection full over all three."""
    leaves = [*sanctions_children, "ru_cbr_banks"]
    remote = {
        "datasets": [
            {"name": "default", "children": ["sanctions", "ru_cbr_banks"]},
            {"name": "sanctions", "children": sanctions_children},
            *({"name": name, "tags": ["list.sanction"]} for name in leaves),
        ]
    }
    path = tmp_path / f"catalog-{'-'.join(sanctions_children)}.yml"
    path.write_text(yaml.safe_dump(remote))
    manifest = Manifest.model_validate(
        {
            "catalogs": [{"url": path.as_uri(), "scope": "sanctions"}],
            "datasets": [
                {"name": "offshoreleaks"},
                {"name": "blocklist", "tags": ["list.internal"]},
                {
                    "name": "full",
                    "children": ["offshoreleaks", "blocklist", "sanctions"],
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
        await load_catalog(tmp_path, ["us_ofac", "gb_hmt"]),
        await load_catalog(tmp_path, ["us_ofac", "eu_fsf"]),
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
        pytest.param("eu_fsf", id="added-since"),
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


def test_manifest_collection_with_children_not_indexed(catalogs: Catalogs):
    assert catalogs.build(["blocklist"]).resolve("full") == {
        "idx-blocklist": {"blocklist"}
    }


def test_no_indexes(catalogs: Catalogs):
    indexed = catalogs.build([])
    assert indexed.resolve("full") == {}
    with pytest.raises(InvalidDatasetQuery, match="sanctions"):
        indexed.resolve("sanctions")


def test_describes(catalogs: Catalogs):
    indexed = catalogs.build()
    assert indexed.describes({"idx-sanctions", "idx-blocklist"})
    assert not indexed.describes({"idx-sanctions", "idx-sanctions-new"})
