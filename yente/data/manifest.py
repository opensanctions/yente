import os.path
from typing import Any, cast

from followthemoney.dataset import DataCatalog
from pydantic import BaseModel, field_validator

from yente.data.dataset import Dataset
from yente.data.loader import load_yaml_url
from yente.exc import YenteConfigError
from yente.logs import get_logger

log = get_logger(__name__)


class CatalogManifest(BaseModel):
    """A CatalogManifest specifies from where to load a catalog and which datasets to load from it.

    A catalog is a collection of datasets. The OpenSanctions catalog, for example, is available
    at https://data.opensanctions.org/datasets/latest/default/catalog.json and lists all datasets
    included in the default collection archive."""

    # The URL to load the catalog from.
    url: str
    # Token to set in the Authorization header. Also supports environment variable expansion.
    auth_token: str | None = None
    scope: str | None = None
    scopes: list[str] = []
    namespace: bool | None = None
    resource_name: str | None = None
    resource_type: str | None = None

    @field_validator("auth_token")
    @classmethod
    def expand_auth_token(cls, v: str | None) -> str | None:
        """Expand environment variables in the auth_token."""
        if v is not None:
            return os.path.expandvars(v)
        return v

    async def fetch_datasets(self) -> list[dict[str, Any]]:
        """Fetch the datasets from the catalog."""
        data = await load_yaml_url(self.url, auth_token=self.auth_token)
        if self.scope is not None:
            self.scopes.append(self.scope)

        invalid_scopes = set(self.scopes) - {ds["name"] for ds in data["datasets"]}
        if len(invalid_scopes):
            raise YenteConfigError(f"Scopes {invalid_scopes} not found in catalog")

        for ds in data["datasets"]:
            if len(self.scopes):
                ds["load"] = ds["name"] in self.scopes
            if self.namespace is not None:
                ds["namespace"] = self.namespace
            if self.resource_name is not None:
                ds["resource_name"] = self.resource_name
            if self.resource_type is not None:
                ds["resource_type"] = self.resource_type
            if self.auth_token is not None:
                ds["auth_token"] = self.auth_token

        return cast(list[dict[str, Any]], data["datasets"])


class Manifest(BaseModel):
    """A manifest (usually loaded from a YAML configuration file) that specifies datasets
    to be loaded, directly and via catalogs."""

    catalogs: list[CatalogManifest] = []
    datasets: list[dict[str, Any]] = []

    @classmethod
    async def load(cls, manifest_path: str) -> "Manifest":
        """Load a manifest from the given path or URL."""
        data = await load_yaml_url(manifest_path)
        return cls.model_validate(data)

    async def fetch_datasets(self) -> list[dict[str, Any]]:
        """Fetch all datasets specified in the manifest."""

        all_datasets: list[dict[str, Any]] = []
        all_datasets.extend(self.datasets)
        for catalog in self.catalogs:
            all_datasets.extend(await catalog.fetch_datasets())
        # TODO: load remote metadata from a `metadata_url` on each dataset?
        return all_datasets


class Catalog(DataCatalog[Dataset]):
    """A collection of datasets, loaded from a manifest."""

    # The manifest the catalog was loaded from, if any.
    manifest: Manifest | None = None

    @classmethod
    async def load(cls, manifest: Manifest) -> "Catalog":
        catalog = cls(Dataset, {})
        catalog.manifest = manifest

        # Populate the internal catalog from all datasets/catalogs specified in the manifest.
        for dataset_spec in await manifest.fetch_datasets():
            dataset_name = dataset_spec.get("name")
            if dataset_name is not None and catalog.get(dataset_name) is not None:
                raise YenteConfigError(f"Duplicate dataset name: {dataset_name!r}")
            catalog.make_dataset(dataset_spec)

        warn_overlapping_scopes(catalog)
        check_manifest_collections(catalog)
        return catalog


def loaded_scopes(catalog: Catalog) -> list[Dataset]:
    """The datasets indexed as scopes. A loaded scope has entities to index: a
    catalog `scope` without a selected resource has nowhere to load its
    entities from, and isn't indexed."""
    return [
        ds
        for ds in catalog.datasets
        if ds.model.load and ds.model.entities_url is not None
    ]


def warn_overlapping_scopes(catalog: Catalog) -> None:
    """Warn about datasets the catalog would index in more than one scope.
    Overlap isn't rejected: the collections of a remote catalog change without
    the manifest changing, and rejecting would stop index updates. See
    plans/adr/0003-log-overlapping-scopes-rather-than-reject.md. A dataset
    under two collections within one scope is indexed once."""
    scopes_of: dict[str, list[str]] = {}
    for scope in loaded_scopes(catalog):
        for dataset in scope.datasets:
            scopes_of.setdefault(dataset.name, []).append(scope.name)
    overlapping = {
        name: scopes for name, scopes in sorted(scopes_of.items()) if len(scopes) > 1
    }
    if overlapping:
        log.warning(
            "Datasets would be indexed in more than one scope",
            datasets=overlapping,
        )


def manifest_collections(catalog: Catalog) -> list[Dataset]:
    """The collections defined in the manifest's `datasets` section that aren't
    loaded themselves, like `full`."""
    if catalog.manifest is None:
        return []
    collections: list[Dataset] = []
    for spec in catalog.manifest.datasets:
        dataset = catalog.get(spec["name"])
        if dataset is not None and dataset.is_collection and not dataset.model.load:
            collections.append(dataset)
    return collections


def check_manifest_collections(catalog: Catalog) -> None:
    """Reject a manifest `datasets` collection that names a dataset no loaded
    scope indexes, so that once the loaded scopes are indexed, the collection
    selects every dataset it names."""
    collections = manifest_collections(catalog)
    queryable = {c.name for c in collections}
    for scope in loaded_scopes(catalog):
        queryable.update(dataset.name for dataset in scope.datasets)
    for collection in collections:
        for name in sorted(collection.model.children):
            if name not in queryable:
                raise YenteConfigError(
                    f"Collection {collection.name!r} includes {name!r}, "
                    f"which no loaded scope indexes"
                )
