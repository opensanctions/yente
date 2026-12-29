Feature: /v2/match dataset queries are resolved against the indexed scopes
  The datasets /v2/match can query are those the indexes behind the alias
  contain, not those of the available catalog. A dataset the manifest loads
  can't be queried until it's indexed.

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
      | query           | reason                                          |
      | "default"       | in the remote catalog, but not a loaded scope   |
      | "ru_cbr_banks"  | in the remote catalog, outside the loaded scope |
      | "nope"          | not in any catalog                              |
      | "eu_fsf"        | added to the loaded scope since it was indexed  |
      | "offshoreleaks" | defined in the manifest, but not indexed yet    |

  Scenario: A query that selects nothing indexed has no results
    Given only the "blocklist" scope is indexed
    When I match with the dataset query "#list.sanction"
    Then the response has no results
    And the response "searched" is empty

  Scenario: An index without a snapshot serves no datasets
    Given the "sanctions" index has no scope snapshot
    When I match with the dataset query "sanctions"
    Then the response status is 422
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
