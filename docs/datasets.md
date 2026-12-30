# Configuring custom datasets

The yente API server is typically used to query OpenSanctions data, but it can also be used as a general purpose data matching API for other datasets about companies, people, property and so on.

The default configuration of `yente` will index and expose the datasets published by OpenSanctions every time they change. By adding a *manifest file*, you can change this behaviour in several ways:

* Index additional datasets that should be checked by the matching API. This might include large public datasets, or in-house data (such as a customer blocklist, local PEPs list, etc.) that you wish to vet alongside the OpenSanctions data.
* Index only a part of the OpenSanctions data, e.g. only the `sanctions` collection.

Side note: A **dataset** in `yente` is a logical unit that contains a set of entities. However, some datasets are **dataset collections**, which group existing datasets into a combined scope, without containing original entities. For example, the dataset `us_ofac_sdn` (the US sanctions list) is included in the collections `sanctions` and `default`.

The scopes a manifest loads must not overlap: yente rejects a manifest in which a dataset would be indexed in more than one scope, e.g. one that loads both `default` and `sanctions`, or two collections that share a dataset. yente also rejects a manifest that would index a dataset in another scope than the one it's currently indexed in. To move from loading `sanctions` to loading `default`, first deploy a manifest without `sanctions` and wait for its index to be removed, then deploy one that loads `default`. Datasets of `sanctions` can't be queried in between. At startup, yente doesn't start with a rejected manifest. When the manifest is refreshed, yente keeps the previously loaded manifest and logs an error, and an index update with a rejected manifest is skipped.

Multiple catalog or dataset entries should also not include entities with the same IDs. You can use the `namespace` flag in your manifest file to generate dataset-scoped entity IDs upon indexing. This ensures separation, but will negatively interfere with dataset deduplication.

When overlapping collections or datasets are required, you can also deploy multiple instances with different `YENTE_INDEX_NAME` settings to distinguish their indexes in the same ElasticSearch backend.

## Generating FollowTheMoney data

In order for `yente` to import a custom dataset, it must be formatted as a line-based JSON feed of [FollowTheMoney entities]({{ config.extra.opensanctions_url }}/docs/entities/). Entities describe semantic units like people, companies or airplanes that underly the way in which `yente` performs data matching.

There are multiple ways to produce FtM data, but the most convenient is to [import structured data via a mapping file](https://followthemoney.tech/docs/mappings/) using the `ftm` set of command-line tools. This allows reading data from a CSV file or SQL database and converting each row into entities.

There's also a [Python API](https://followthemoney.tech/python/) for creating FtM entities programmatically.

Don't forget to [`ftm aggregate`](https://followthemoney.tech/docs/fragments/) your datasets before indexing them in `yente`!

## Configuring a manifest file

Defining these extra indexing options is handled via a YAML manifest file read by `yente`. (The file needs to be accessible to the application, which may require the use of a [Docker volume](https://docs.docker.com/storage/volumes/) or a Kubernetes [ConfigMap](https://kubernetes.io/docs/concepts/configuration/configmap/#using-configmaps-as-files-from-a-pod)). The manifest file [can also be configured](settings.md) as a HTTP/HTTPS URL which the yente application will download upon startup. An example manifest might look like this:

```yaml
# Import external dataset specifications from OpenSanctions. This will fetch the dataset
# metadata from the given index and make them available to yente.
catalogs:
  - # nb. replace `latest` with a date stamp (e.g. 20220419) to fetch historical
    # OpenSanctions data for a particular day:
    url: "https://delivery.opensanctions.com/datasets/latest/index.json"
    # auth_token will be sent in the Authorization header
    # Get your delivery token from the customer portal: https://www.opensanctions.org/account/bulk/
    auth_token: "$OPENSANCTIONS_DELIVERY_TOKEN"
    # Limit the dataset scope of the entities which will be indexed into yente. Useful
    # values include `default`, `sanctions` or `peps`.
    scope: default
    resource_name: entities.ftm.json

  # Additional data catalogs can be specified. Using catalog entries for additional
  # datasets (rather than dataset entries shown below) has the advantage that a catalog file
  # will specify the latest `version` of each dataset, and thus changes to the datasets in
  # the catalog will automatically trigger a re-index in yente:
  - url: "https://data.opensanctions.org/datasets/latest/banks/catalog.json"
    # Make sure to limit the scope such that two catalog entries don't load datasets
    # with the same name.
    resource_name: entities.ftm.json

# The next section begins to specify non-OpenSanctions datasets that should be exposed
# in the API:
datasets:
  # Example A: fetch a public dataset from a URL and include it in the default search
  # scope defined upstream in OpenSanctions:
  - name: offshoreleaks
    title: ICIJ OffshoreLeaks
    entities_url: https://data.opensanctions.org/datasets/latest/icij_offshoreleaks/entities.ftm.json
  # Example B: a local dataset from a path that is visible within the container used
  # to run the service:
  - name: blocklist
    title: Customer Blocklist
    path: /data/customer-blocklist.json
    # Incrementing the version will force a re-indexing of the data. It must be
    # given as a monotonic increasing number.
    version: "20220419001"
  # Example C: a combined collection that allows querying all entities in its member
  # datasets at the same time. This can be used to specify a custom subset of lists
  # that should be considered in a particular screening process:
  - name: full
    title: Full index
    datasets:
      - offshoreleaks
      - blocklist
      # include OpenSanctions collections:
      - sanctions
```

### Querying datasets

`/v2/match` can query the datasets as they were when their index was built:

* the scopes the manifest loads, like `sanctions` above, and the datasets they contain,
* the datasets defined in the manifest's `datasets` section, like `offshoreleaks` and `blocklist` above,
* collections defined in the manifest's `datasets` section, like `full` above.

Other datasets in a catalog the manifest lists can't be queried, and a query for them gets a 422 response. In the example above, that includes the OpenSanctions `default` collection, since only its `sanctions` scope is loaded.

A dataset can only be queried once it's indexed. Until then, a query naming it gets a 422 response, for example right after yente is first started, a scope was added to the manifest, or a dataset was added to a loaded scope since the scope's index was built. Tags and the collections of a catalog, like `sanctions`, select the datasets that are indexed, as they were indexed.

A collection defined in the manifest's `datasets` section without being loaded itself, like `full` above, may only include datasets that the loaded scopes index, or other such collections. Otherwise, yente rejects the manifest. A query that names such a collection before every dataset it includes is indexed gets a 503 response, and can be retried.

A `/v2/match` response lists the data its results come from in `searched`: each loaded scope in whose index the query selected datasets, with the version it was indexed at, and each collection from the manifest's `datasets` section that the query names, with the version the manifest gives it, if any.

`/v2/match` uses the dataset query in `YENTE_DEFAULT_DATASET` when a request doesn't give one. It defaults to `default`, so with a manifest like the one above, set it to a dataset that can be queried, like `full`. Otherwise, requests that don't give a dataset query fail.

### Dataset versions

yente re-indexes a dataset when its version is newer than the version in the index. The version is also part of the index name. When a dataset gives no `version`, yente generates one when it loads the manifest, as a timestamp like `20220419103000`, from the first of these that is available:

1. the dataset's `last_export`,
2. for a `path` or `file://` URL, the file's modification time,
3. the time the yente process started.

So a dataset fetched from a URL without a `version` or `last_export`, like Example A above, is re-indexed only when yente starts. Its version changes with every new process, even if the data hasn't changed. When `yente reindex` is run as a scheduled job, each run is a new process, so such a dataset is fully re-indexed on every run. Give such a dataset a `version` that changes with its data, or load it via a catalog that does.

### Learn more

* [FollowTheMoney documentation](https://followthemoney.tech/)
* FtM was designed for [Aleph](https://openaleph.org/), an investigations data platform
