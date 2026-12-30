Feature: Reporting which data was searched
  The response says which data the results come from:
  - each loaded scope in whose index the query selected datasets, with the
    version it was indexed at
  - each collection from the manifest's `datasets` section that the query
    names, with its version in the manifest

  The report comes from the indexed catalog the search was filtered by. A
  selected dataset indexed in more than one scope was searched in each of them.

  Background:
    Given the manifest loads the scopes "sanctions", "offshoreleaks" and "blocklist"
    And it defines the collection "full" containing all three at version "3", which isn't loaded itself
    And "sanctions" is indexed at version "20261216120000"
    And "offshoreleaks" is indexed at version "20261201000000"
    And "blocklist" is indexed at version "20261210093000"

  Scenario: The response lists the scopes and manifest `datasets` collections searched
    When I match with the dataset query "full"
    Then the response "searched" is:
      | name          | version        |
      | blocklist     | 20261210093000 |
      | full          | 3              |
      | offshoreleaks | 20261201000000 |
      | sanctions     | 20261216120000 |

  Scenario: A manifest `datasets` collection without a version is listed without one
    Given the manifest gives "full" no version
    When I match with the dataset query "full"
    Then the response "searched" lists "full" with the version null

  Scenario: A manifest `datasets` collection is only listed when the query names it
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

  Scenario: A dataset indexed in more than one scope is listed under each
    Given "us_ddtc_debarred" is indexed in both "sanctions" and "blocklist"
    When I match with the dataset query "us_ddtc_debarred"
    Then the response "searched" is:
      | name      | version        |
      | blocklist | 20261210093000 |
      | sanctions | 20261216120000 |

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

  # See plans/adr/0002-detect-stale-indexed-catalog-from-search.md for why
  # the indexed catalog can describe a removed index until it's next rebuilt.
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
