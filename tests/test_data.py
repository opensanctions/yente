from pathlib import Path

import pytest
import yaml
from followthemoney import model
from followthemoney.names import entity_names
from rigour.names import NamePartTag
from structlog.testing import capture_logs

import yente.data
from yente import settings
from yente.data import get_available_catalog, refresh_catalog
from yente.data.dataset import Dataset
from yente.data.loader import load_json_lines
from yente.data.manifest import Catalog, Manifest, loaded_scopes
from yente.data.util import expand_dates, get_url_local_path
from yente.exc import YenteConfigError

from .conftest import patch_catalog_response


def _resource_dataset_spec(checksum: str) -> dict:
    return {
        "name": "test_dataset",
        "title": "Test Dataset",
        "resource_name": "entities.ftm.json",
        "resources": [
            {
                "name": "entities.ftm.json",
                "url": "https://example.com/entities.ftm.json",
                "checksum": checksum,
                "mime_type": "application/json+ftm",
            }
        ],
    }


def test_dataset_captures_checksum_when_verify_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "VERIFY_CHECKSUM", True)
    dataset = Dataset(_resource_dataset_spec("abc123"))
    assert dataset.model.entities_url == "https://example.com/entities.ftm.json"
    assert dataset.model.entities_checksum == "abc123"


def test_dataset_skips_checksum_when_verify_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "VERIFY_CHECKSUM", False)
    dataset = Dataset(_resource_dataset_spec("abc123"))
    assert dataset.model.entities_url == "https://example.com/entities.ftm.json"
    assert dataset.model.entities_checksum is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_test_dataset")
async def test_manifest():
    catalog = await get_available_catalog()
    assert len(catalog.datasets), catalog.datasets


@pytest.mark.asyncio
async def test_manifest_with_auth_token():
    catalog_response_data = {"datasets": []}

    with patch_catalog_response(catalog_response_data) as (
        mock_client,
        mock_client_constructor,
    ):
        await Catalog.load(
            manifest=Manifest.model_validate(
                {
                    "catalogs": [
                        {
                            "url": "https://delivery.example.com/datasets/latest/index.json",
                            "auth_token": "secretsecret",
                        }
                    ],
                }
            )
        )
        # Assert that AsyncClient was constructed with the correct auth parameter
        mock_client_constructor.assert_called_once()
        client_constructor_kwargs = mock_client_constructor.call_args.kwargs
        assert client_constructor_kwargs["auth"].auth_token == "secretsecret"

        mock_client.get.assert_called_once()


@pytest.mark.asyncio
async def test_manifest_with_auth_token_env_expansion(monkeypatch):
    monkeypatch.setenv("TEST_CATALOG_AUTH_TOKEN", "secretenv")

    catalog_response_data = {"datasets": []}

    with patch_catalog_response(catalog_response_data) as (
        mock_client,
        mock_client_constructor,
    ):
        await Catalog.load(
            manifest=Manifest.model_validate(
                {
                    "catalogs": [
                        {
                            "url": "https://delivery.example.com/datasets/latest/index.json",
                            "auth_token": "$TEST_CATALOG_AUTH_TOKEN",
                        }
                    ],
                }
            )
        )
        # Assert that AsyncClient was constructed with the correct auth parameter
        mock_client_constructor.assert_called_once()
        client_constructor_kwargs = mock_client_constructor.call_args.kwargs
        assert client_constructor_kwargs["auth"].auth_token == "secretenv"

        mock_client.get.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.usefixtures("parteispenden_test_dataset")
async def test_local_dataset():
    catalog = await get_available_catalog()
    ds = catalog.require("parteispenden")
    assert ds.model.load
    assert ds.model.entities_url is not None
    assert "entities.ftm.json" in ds.model.entities_url
    lines = []
    async for line in load_json_lines(ds.model.entities_url, "test"):
        lines.append(line)
    assert len(lines) > 10, lines


@pytest.mark.asyncio
@pytest.mark.usefixtures("parteispenden_test_dataset")
async def test_catalog_and_local_dataset():
    """Test that a datasets and catalog datasets are both loaded into the internal catalog."""
    catalog_response_data = {"datasets": [{"name": "eu_fsf", "title": "EU FSF"}]}

    with patch_catalog_response(catalog_response_data):
        catalog = await Catalog.load(
            manifest=Manifest.model_validate(
                {
                    "catalogs": [
                        {
                            # The response is mocked, so we can use any URL.
                            "url": "https://data.example.com/datasets/latest/index.json",
                        }
                    ],
                    "datasets": [
                        {
                            "name": "parteispenden",
                            "title": "German political party donations",
                        }
                    ],
                }
            )
        )

    assert len(catalog.datasets) == 2
    assert catalog.has("eu_fsf")
    assert catalog.has("parteispenden")


@pytest.mark.asyncio
async def test_catalog_with_invalid_scope():
    catalog_response_data = {"datasets": [{"name": "eu_fsf", "title": "EU FSF"}]}
    with patch_catalog_response(catalog_response_data), pytest.raises(YenteConfigError):
        await Catalog.load(
            manifest=Manifest.model_validate(
                {
                    "catalogs": [
                        {
                            "url": "https://data.opensanctions.org/datasets/latest/index.json",
                            "scope": "invalid",
                        }
                    ],
                }
            )
        )


def entities(name: str) -> str:
    return f"https://data.example.com/{name}/entities.ftm.json"


def indexable(name: str, *children: str) -> dict:
    return {"name": name, "children": list(children), "entities_url": entities(name)}


# A remote catalog in which us_ofac is in both the sanctions and crime
# collections, and every dataset has entities to index.
OVERLAPPING_CATALOG = {
    "datasets": [
        indexable("default", "sanctions", "crime"),
        indexable("sanctions", "us_ofac", "gb_hmt"),
        indexable("crime", "us_ofac", "interpol"),
        indexable("us_ofac"),
        indexable("gb_hmt"),
        indexable("interpol"),
    ]
}

CATALOG_URL = "https://data.example.com/datasets/latest/index.json"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "manifest,dataset",
    [
        pytest.param(
            {"catalogs": [{"url": CATALOG_URL, "scopes": ["default", "sanctions"]}]},
            "sanctions",
            id="scope-inside-scope",
        ),
        pytest.param(
            {"catalogs": [{"url": CATALOG_URL, "scopes": ["sanctions", "crime"]}]},
            "us_ofac",
            id="scopes-share-leaf",
        ),
        pytest.param(
            {
                "catalogs": [{"url": CATALOG_URL, "scope": "sanctions"}],
                "datasets": [
                    {
                        "name": "watchlist",
                        "children": ["gb_hmt"],
                        "entities_url": entities("watchlist"),
                        "load": True,
                    }
                ],
            },
            "gb_hmt",
            id="manifest-collection-loaded-over-scope",
        ),
    ],
)
async def test_catalog_with_overlapping_scopes(manifest, dataset):
    with patch_catalog_response(OVERLAPPING_CATALOG), capture_logs() as logs:
        await Catalog.load(Manifest.model_validate(manifest))
    [warning] = [log for log in logs if log["log_level"] == "warning"]
    assert warning["event"] == "Datasets would be indexed in more than one scope"
    assert dataset in warning["datasets"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "manifest",
    [
        pytest.param(
            {"catalogs": [{"url": CATALOG_URL, "scope": "default"}]},
            id="leaf-in-two-collections-of-one-scope",
        ),
        pytest.param(
            {
                "catalogs": [{"url": CATALOG_URL, "scope": "sanctions"}],
                "datasets": [
                    {
                        "name": "full",
                        "children": ["sanctions", "blocklist"],
                    },
                    {"name": "blocklist", "entities_url": entities("blocklist")},
                ],
            },
            id="manifest-collection-not-loaded",
        ),
        pytest.param(
            {"catalogs": [{"url": CATALOG_URL}]},
            id="every-leaf-its-own-scope",
        ),
    ],
)
async def test_catalog_with_disjoint_scopes(manifest):
    with patch_catalog_response(OVERLAPPING_CATALOG), capture_logs() as logs:
        await Catalog.load(Manifest.model_validate(manifest))
    assert [log for log in logs if log["log_level"] == "warning"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "child",
    [
        pytest.param("nope", id="not-in-any-catalog"),
        pytest.param("interpol", id="outside-loaded-scopes"),
    ],
)
async def test_manifest_collection_naming_dataset_not_indexed(child):
    manifest = {
        "catalogs": [{"url": CATALOG_URL, "scope": "sanctions"}],
        "datasets": [{"name": "full", "children": ["sanctions", child]}],
    }
    with (
        patch_catalog_response(OVERLAPPING_CATALOG),
        pytest.raises(YenteConfigError, match=f"'full' includes '{child}'"),
    ):
        await Catalog.load(Manifest.model_validate(manifest))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "datasets",
    [
        pytest.param(
            [{"name": "uk_us", "children": ["us_ofac", "gb_hmt"]}],
            id="within-loaded-scope",
        ),
        pytest.param(
            [
                {"name": "full", "children": ["sanctions"]},
                {"name": "everything", "children": ["full"]},
            ],
            id="over-manifest-collection",
        ),
    ],
)
async def test_manifest_collection_over_indexed_datasets(datasets):
    manifest = {
        "catalogs": [{"url": CATALOG_URL, "scope": "sanctions"}],
        "datasets": datasets,
    }
    with patch_catalog_response(OVERLAPPING_CATALOG):
        await Catalog.load(Manifest.model_validate(manifest))


@pytest.mark.asyncio
async def test_catalog_loaded_collection_over_leaves_without_entities():
    """Like the offline example in the firewall docs: the catalog's leaves have
    no entities to load, so they aren't loaded, and only the collection over
    them is indexed."""
    catalog = {
        "datasets": [{"name": "default", "children": ["us_ofac"]}, {"name": "us_ofac"}]
    }
    manifest = {
        "catalogs": [{"url": CATALOG_URL}],
        "datasets": [
            {
                "name": "offline",
                "children": ["default"],
                "entities_url": entities("offline"),
                "load": True,
            }
        ],
    }
    with patch_catalog_response(catalog):
        loaded = await Catalog.load(Manifest.model_validate(manifest))
    assert not loaded.require("us_ofac").model.load
    assert [ds.name for ds in loaded_scopes(loaded)] == ["offline"]


def test_get_url_local_path():
    out = get_url_local_path("http://banana.com/bla.txt")
    assert out is None
    out = get_url_local_path("https://banana.com/bla.txt")
    assert out is None
    out = get_url_local_path("file:///etc/passwd")
    assert isinstance(out, Path)
    assert "/etc/passwd" in out.as_posix()
    out = get_url_local_path("/etc/passwd")
    assert isinstance(out, Path)
    assert "/etc/passwd" in out.as_posix()
    out = get_url_local_path(__file__)
    assert isinstance(out, Path)

    with pytest.raises(RuntimeError):
        get_url_local_path("/no/such/path.csv")


def test_entity_names():
    person = model.make_entity("Person")
    person.add("name", "Vladimir Putin")
    person.add("name", "Влади́мир Влади́мирович ПУ́ТИН")
    person.add("name", "Влади́мир В. ПУ́ТИН")
    names = entity_names(person)
    for name in names:
        assert name.form in [
            "vladimir putin",
            "влади́мир влади́мирович пу́тин",
            "влади́мир в. пу́тин",
        ]
        for part in name.parts:
            assert part.form in [
                "vladimir",
                "putin",
                "путин",
                "влади́мир",
                "владимирович",
                "владимир",
                "в",
                "пу́тин",
            ]
            if part.form == "в":
                assert not part.metaphone

    company = model.make_entity("Company")
    company.add("name", "OAO Gazprom")
    for name in entity_names(company):
        assert name.form == "ao gazprom"
        for part in name.parts:
            if part.form == "ao":
                assert part.tag == NamePartTag.LEGAL


def test_expand_dates():
    dates = ["2023-01-01"]
    expanded = expand_dates(dates)
    assert len(expanded) == 3
    assert "2023" in expanded
    assert "2023-01" in expanded
    assert "2023-01-01" in expanded
    dates = ["2023-01-01", "2022"]
    expanded = expand_dates(dates)
    assert len(expanded) == 4
    assert "2022" in expanded


@pytest.fixture
def invalid_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A manifest with a collection including a dataset no loaded scope
    indexes."""
    manifest = {"datasets": [{"name": "full", "children": ["blocklist"]}]}
    path = tmp_path / "manifest.yml"
    path.write_text(yaml.safe_dump(manifest))
    monkeypatch.setattr(settings, "MANIFEST", str(path))


@pytest.mark.asyncio
@pytest.mark.usefixtures("invalid_manifest")
async def test_refresh_with_invalid_manifest_at_startup(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(yente.data, "_available_catalog", None)
    with pytest.raises(YenteConfigError, match="blocklist"):
        await refresh_catalog()


@pytest.mark.asyncio
@pytest.mark.usefixtures("invalid_manifest")
async def test_refresh_with_invalid_manifest_keeps_previous_catalog(
    monkeypatch: pytest.MonkeyPatch,
):
    previous = Catalog(Dataset, {})
    monkeypatch.setattr(yente.data, "_available_catalog", previous)
    await refresh_catalog()
    assert yente.data._available_catalog is previous
