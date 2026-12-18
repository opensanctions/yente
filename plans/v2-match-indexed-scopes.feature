# https://github.com/opensanctions/yente/issues/1281
#
# Scenarios tagged @planned describe behaviour we've settled on but not yet
# implemented. Untagged scenarios are implemented on this branch.

Feature: Scope snapshots
  Each entity index records the scope it was built from, so that what an index
  contains can be known without the available catalog, which may have changed
  since, or differ between yente instances sharing the search backend.

  Background:
    Given the manifest loads the scope "sanctions"
    And "sanctions" contains "us_ofac" and "gb_hmt"
    And the catalog also contains "ru_cbr_banks", outside "sanctions"

  Scenario: Building an index writes its snapshot
    When the "sanctions" index is built
    Then a scope snapshot is stored under the new index's name
    And it contains "sanctions", "us_ofac" and "gb_hmt"
    And it does not contain "ru_cbr_banks"

  Scenario: The snapshot is written before the index joins the alias
    When the "sanctions" index is built
    Then its snapshot exists before the index is added to the entity alias

  Scenario: Snapshots don't store yente-only or secret fields
    When a scope snapshot is written
    Then its datasets are serialised as FollowTheMoney datasets
    And they don't include "index_current", "index_version" or "auth_token"

  Scenario: Snapshots of deleted indexes are removed
    Given an index has been deleted by index cleanup
    When index cleanup runs
    Then the snapshot of the deleted index is removed

  Scenario: Existing indexes are rebuilt to get snapshots
    Given an index built before snapshots were written
    When yente runs with INDEX_VERSION "022"
    Then every scope is reindexed with a snapshot


Feature: /v2/match dataset queries are resolved against the indexed scopes
  The datasets /v2/match can query are those the indexes behind the alias
  contain, not those of the available catalog.

  Background:
    Given a remote catalog with "default" containing "sanctions" and "ru_cbr_banks"
    And the manifest loads the scope "sanctions" from that catalog
    And the manifest's datasets section defines "offshoreleaks" and "blocklist"
    And it defines the collection "full" over "sanctions", "offshoreleaks" and "blocklist", which isn't loaded itself
    And the "sanctions" index was built when "sanctions" contained "us_ofac" and "gb_hmt"
    And the available catalog has since been refreshed with "sanctions" containing "us_ofac" and "eu_fsf"

  Scenario: Querying a loaded scope selects its datasets as indexed
    When I match with the dataset query "sanctions"
    Then the search is filtered by "us_ofac" and "gb_hmt"

  Scenario: A dataset removed from the catalog since indexing is still queryable
    When I match with the dataset query "gb_hmt"
    Then the search is filtered by "gb_hmt"

  Scenario: A manifest collection that isn't loaded is queryable
    When I match with the dataset query "full"
    Then the search is filtered by "us_ofac", "gb_hmt", "offshoreleaks" and "blocklist"

  Scenario: A manifest collection resolves to the indexed datasets only
    Given only the "blocklist" scope is indexed
    When I match with the dataset query "full"
    Then the search is filtered by "blocklist"

  Scenario Outline: Tags, "not" and "and" are evaluated against the indexed datasets
    When I match with the dataset query <query>
    Then the search is filtered by <datasets>

    Examples:
      | query                                    | datasets                                   |
      | "#list.sanction"                         | "us_ofac", "gb_hmt"                        |
      | {"not": "sanctions"}                     | "offshoreleaks", "blocklist"               |
      | {"and": ["full", {"not": "#list.internal"}]} | "us_ofac", "gb_hmt", "offshoreleaks"   |

  Scenario Outline: Datasets that aren't indexed can't be queried
    When I match with the dataset query <query>
    Then the response status is 422
    And the error says the dataset is unknown

    Examples:
      | query          | reason                                         |
      | "default"      | in the remote catalog, but not a loaded scope  |
      | "ru_cbr_banks" | in the remote catalog, outside the loaded scope |
      | "nope"         | not in any catalog                             |

  Scenario: An index without a snapshot doesn't make its datasets queryable
    Given the "sanctions" index has no scope snapshot
    When I match with the dataset query "sanctions"
    Then the response status is 503
    And a warning is logged that the index has no scope snapshot
    And there is no fallback to the available catalog

  Scenario: An index of a scope no longer loaded is queryable until it's deleted
    Given an index of the scope "old_list" is behind the alias
    And the manifest no longer loads "old_list"
    When I match with the dataset query "old_list"
    Then the search is filtered by "old_list"
    But the dataset query "full" doesn't select "old_list"

  Scenario: Without any index, unknown datasets are still rejected
    Given no index is behind the alias
    When I match with the dataset query "nope"
    Then the response status is 422

  Scenario: The default dataset must be queryable
    Given YENTE_DEFAULT_DATASET is "default"
    And "default" is not a loaded scope
    When I match without "filters.datasets"
    Then the response status is 422
    And yente still starts, without checking YENTE_DEFAULT_DATASET

  Scenario: The default dataset can name a manifest collection
    Given YENTE_DEFAULT_DATASET is "full"
    When I match without "filters.datasets"
    Then the search is filtered by the datasets "full" selects


Feature: A dataset is only ever indexed in one scope
  So that the index serving a dataset is never ambiguous, loaded scopes don't
  overlap, and a dataset can't move to another scope while it's indexed. The
  manifest is checked against the indexed catalog, built from the snapshots of
  the indexes behind the alias, which all yente instances sharing the search
  backend see.

  Scenario Outline: A manifest with overlapping loaded scopes is rejected
    Given a manifest that loads <scopes>
    When the available catalog is refreshed
    Then the manifest is rejected
    And the error names <dataset>

    Examples:
      | scopes                                         | dataset    |
      | "default" and "sanctions", from one catalog    | "sanctions" |
      | "sanctions" and "crime", which share "us_ofac" | "us_ofac"  |

  Scenario: A leaf under two collections within one loaded scope is accepted
    Given a manifest that loads "default"
    And "us_ofac" is under both "sanctions" and "crime" within "default"
    When the available catalog is refreshed
    Then the manifest is accepted

  Scenario: A loaded dataset with nothing to index doesn't count as a scope
    Given a manifest that loads every dataset of a catalog without a resource name
    And loads a collection "offline" over "default", with its own entities URL
    When the available catalog is refreshed
    Then the manifest is accepted
    And only "offline" is indexed

  Scenario: A manifest collection over loaded scopes is accepted
    Given a manifest that loads "sanctions" and "offshoreleaks"
    And defines the collection "full" over both, which isn't loaded itself
    When the available catalog is refreshed
    Then the manifest is accepted

  Scenario: Moving a dataset to another scope in one step is rejected
    Given the indexed catalog has "us_ofac" in the "sanctions" index
    And the manifest changes from loading "sanctions" to loading "default"
    When the available catalog is refreshed
    Then the manifest is rejected
    And the error names "us_ofac", its scope "sanctions" and its index

  Scenario: An index update with a dataset moving scope is skipped
    Given the indexed catalog has "us_ofac" in the "sanctions" index
    And the available catalog loads "default"
    When the index update runs
    Then an error is logged
    And no index is built or deleted

  Scenario: Moving a dataset to another scope in two deploys
    Given the indexed catalog has "us_ofac" in the "sanctions" index
    When the manifest is deployed without "sanctions"
    And the index update deletes the "sanctions" index and its snapshot
    And the manifest is then deployed loading "default"
    Then the manifest is accepted
    And "default" is indexed

  Scenario: A rejected manifest keeps the previous available catalog
    Given yente is running with an accepted manifest
    When a refresh finds the manifest invalid
    Then the previous available catalog is kept
    And the rejection is logged

  Scenario: A rejected manifest at startup stops yente from starting
    Given a manifest with overlapping loaded scopes
    When yente starts
    Then it fails to start

  Scenario: Instances with different manifests can't both index a dataset
    Given two yente instances share the search backend
    And one loads "sanctions" and the other loads "default"
    When both run an index update
    Then the check runs inside the indexing lock, against an indexed catalog built from the alias
    And only the first instance indexes its scope
    And the second instance's manifest is rejected

  Scenario: An index without a snapshot is checked by its index name
    Given an index built before scope snapshots, for the scope "sanctions"
    And the manifest changes from loading "sanctions" to loading "default"
    When the available catalog is refreshed
    Then the manifest is rejected

  Scenario: A dataset in more than one snapshot is an invariant violation
    Given the snapshots of two indexes behind the alias both contain "us_ofac"
    When the indexed catalog is built
    Then an error is logged
    When I match with a dataset query that selects "us_ofac"
    Then the response status is 503

  Scenario: Datasets under a collection in more than one snapshot are ambiguous
    Given the snapshots of two indexes behind the alias both contain "sanctions"
    And one has "gb_hmt" under "sanctions", and the other "eu_fsf"
    When I match with the dataset query "gb_hmt"
    Then the response status is 503

  Scenario: Datasets in one snapshot beside ambiguous ones can be queried
    Given the snapshots of two indexes behind the alias both contain "us_ofac"
    And only one contains "interpol"
    When I match with the dataset query "interpol"
    Then the search is filtered by "interpol"


Feature: Datasets the manifest loads but no index serves yet
  A dataset the manifest loads will be queryable once it's indexed, so a
  query that needs it is told to retry. A dataset the manifest doesn't load
  is still a 422.

  Background:
    Given the manifest loads the scopes "sanctions", "offshoreleaks" and "blocklist"
    And it defines the collection "full" over all three, which isn't loaded itself

  Scenario Outline: A query needing a scope with no index yet gets a 503
    Given <situation>
    When I match with the dataset query <query>
    Then the response status is 503
    And the response names the datasets not indexed yet

    Examples:
      | situation                                             | query            |
      | no index is behind the alias                          | "sanctions"      |
      | no index is behind the alias                          | "full"           |
      | the manifest has just added the scope "offshoreleaks" | "offshoreleaks"  |
      | the "sanctions" index has no scope snapshot           | "sanctions"      |
      | the "sanctions" scope has no index yet                | "#list.sanction" |

  Scenario Outline: A dataset added to an indexed scope gets a 503 when named
    Given "eu_fsf" was added to "sanctions" since it was indexed
    When I match with the dataset query <query>
    Then the response status is 503

    Examples:
      | query                            |
      | "eu_fsf"                         |
      | {"and": ["full", "eu_fsf"]}      |
      | {"not": "eu_fsf"}                |

  Scenario Outline: An indexed scope is served as it was indexed
    Given "eu_fsf" was added to "sanctions" since it was indexed
    When I match with the dataset query <query>
    Then the search is filtered by "us_ofac" and "gb_hmt"

    Examples:
      | query            |
      | "sanctions"      |
      | "#list.sanction" |

  Scenario: Only the scopes a query needs count
    Given the "offshoreleaks" scope hasn't been indexed
    And the "sanctions" scope has
    When I match with the dataset query "sanctions"
    Then the search is filtered by "us_ofac" and "gb_hmt"

  Scenario: A query over a collection needs all its loaded scopes
    Given the "offshoreleaks" scope hasn't been indexed
    When I match with the dataset query "full"
    Then the response status is 503

  Scenario: An older indexed catalog is rebuilt before a 503
    Given the indexed catalog was built more than 5 seconds ago
    And the "beta" index has joined the alias since
    When I match with a dataset query that needs "beta"
    Then the indexed catalog is rebuilt from the alias
    And the search is filtered by the datasets of "beta"

  Scenario: A recent indexed catalog isn't rebuilt before a 503
    Given the indexed catalog was built less than 5 seconds ago
    When I match with a dataset query that needs a scope with no index
    Then the response status is 503
    And the alias isn't listed


Feature: The search detects indexes it doesn't know about
  Several yente instances can share one search backend, e.g. for scalability
  or redundancy. Only one of them reindexes, usually a separate
  `yente reindex` process, so the others aren't told when an index joins or
  leaves the alias. Each instance caches its indexed catalog, and needs to
  find out when it's stale.

  Rather than listing the alias on every request, the candidate search
  reports the indexes it ran against. An index the catalog doesn't describe
  shows the catalog is stale as soon as it's searched. The cost is one
  repeated search per instance per reindex.

  The search doesn't report empty indexes, so an index missing from its report
  may be empty rather than removed. Unless empty scopes are rejected, a
  missing index can't be taken to mean the catalog is stale. The catalog then
  keeps describing a removed index until it's next rebuilt: when a search
  reports an index it doesn't describe, or the available catalog is
  refreshed. Results are still right, since a removed index has nothing to
  return.

  Scenario: An index unknown to the indexed catalog causes a rebuild and a repeated search
    Given the indexed catalog describes only the "alpha" index
    And a "beta" index has since joined the alias
    When I match
    Then the search reports it ran against "alpha" and "beta"
    And the indexed catalog is rebuilt from the alias
    And the search is repeated with the datasets selected by the rebuilt catalog

  Scenario: The request fails if the indexes keep changing
    Given every search runs against an index the indexed catalog doesn't describe
    When I match
    Then the search is repeated at most 2 times
    And the response status is 503
    And the response doesn't contain results from the wrong catalog

  Scenario: A removed index doesn't make the catalog stale until it's next rebuilt
    Given the indexed catalog describes an index that has since been removed from the alias
    When I match
    Then the search doesn't report that index
    And the search is not repeated
    And the indexed catalog still describes that index

  Scenario: An empty index is never reported by the search
    Given an index behind the alias contains no documents
    When I match
    Then the search doesn't report that index
    And the search is not repeated for it

  Scenario: Concurrent requests rebuild an outdated catalog once
    Given two requests find the same indexed catalog outdated
    When both rebuild it
    Then the alias is listed and the snapshots read only once

  Scenario: The indexed catalog follows the available catalog
    When the available catalog is refreshed
    Then the next request rebuilds the indexed catalog from the alias


Feature: Reporting which data was searched
  The response says which data the results come from:
  - each loaded scope in whose index the query selected datasets, with the
    version it was indexed at
  - each collection from the manifest's `datasets` section that the query
    names, with its version in the manifest

  The report comes from the indexed catalog the search was filtered by. A
  dataset is only ever in one index, so each selected dataset was searched in
  exactly one of them.

  Background:
    Given the manifest loads the scopes "sanctions", "offshoreleaks" and "blocklist"
    And it defines the collection "full" over all three at version "3", which isn't loaded itself
    And "sanctions" is indexed at version "20261216120000"
    And "offshoreleaks" is indexed at version "20261201000000"
    And "blocklist" is indexed at version "20261210093000"

  Scenario: The response lists the scopes and manifest collections searched
    When I match with the dataset query "full"
    Then the response "searched" is:
      | name          | version        |
      | blocklist     | 20261210093000 |
      | full          | 3              |
      | offshoreleaks | 20261201000000 |
      | sanctions     | 20261216120000 |

  Scenario: A manifest collection without a version is listed without one
    Given the manifest gives "full" no version
    When I match with the dataset query "full"
    Then the response "searched" lists "full" with the version null

  Scenario: A manifest collection is only listed when the query names it
    When I match with the dataset query "offshoreleaks"
    Then the response "searched" doesn't list "full"

  Scenario: Scopes in whose index the query selected nothing aren't listed
    When I match with the dataset query "us_ofac"
    Then the response "searched" is:
      | name      | version        |
      | sanctions | 20261216120000 |

  Scenario: Datasets within a scope aren't listed
    When I match with the dataset query ["us_ofac", "gb_hmt"]
    Then the response "searched" lists only "sanctions"

  Scenario: The default dataset query is reported like any other
    Given YENTE_DEFAULT_DATASET is "full"
    When I match without "filters.datasets"
    Then the response "searched" lists "full", "blocklist", "offshoreleaks" and "sanctions"

  Scenario: The version is the one indexed, not the available catalog's
    Given the available catalog has since been refreshed with "sanctions" at version "20261217060000"
    And "sanctions" hasn't been indexed again
    When I match with the dataset query "sanctions"
    Then the response "searched" lists "sanctions" at version "20261216120000"

  Scenario: Scopes are listed whether or not they have results
    Given no entity in "offshoreleaks" matches the query
    When I match with the dataset query "full"
    Then the response "searched" lists "offshoreleaks"

  Scenario: The scope of an empty index is listed
    Given the "blocklist" index has no entities
    When I match with the dataset query "full"
    Then the response "searched" lists "blocklist"

  Scenario: A repeated search reports the rebuilt catalog
    Given the indexed catalog was built before "sanctions" was indexed at version "20261217060000"
    When I match with the dataset query "sanctions"
    Then the search is repeated with the rebuilt catalog
    And the response "searched" lists "sanctions" at version "20261217060000"

  # See "The search detects indexes it doesn't know about" for why the indexed
  # catalog can describe a removed index.
  Scenario: The scope of an index removed since the catalog was built is still listed
    Given the indexed catalog still describes a removed index of "old_list"
    When I match with the dataset query "old_list"
    Then the response "searched" lists "old_list"

  Scenario: A response without matches still lists what was searched
    Given no entity matches the query
    When I match with the dataset query "sanctions"
    Then the response has no results
    And the response "searched" lists "sanctions"

  Scenario: Error responses have no "searched"
    When I match with a dataset query that gets a 422 or a 503
    Then the response has no "searched"
