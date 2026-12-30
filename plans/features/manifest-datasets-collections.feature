Feature: Manifest `datasets` collections
  A collection the manifest's `datasets` section defines without loading it,
  like `full`, selects the datasets it names, which loaded scopes index. A
  manifest naming a dataset no loaded scope indexes is rejected. A query that
  needs the collection before all its datasets are indexed is told to retry,
  rather than search fewer datasets than the collection names.

  Background:
    Given the manifest loads the scopes "sanctions", "offshoreleaks" and "blocklist"
    And it defines the collection "full" containing all three, which isn't loaded itself

  Scenario Outline: A collection naming a dataset no loaded scope indexes is rejected
    Given "full" also names <dataset>, which <reason>
    When the available catalog is refreshed
    Then the manifest is rejected
    And the error names "full" and <dataset>

    Examples:
      | dataset        | reason                                            |
      | "nope"         | isn't in any catalog                              |
      | "ru_cbr_banks" | is in the remote catalog, outside the loaded scopes |

  Scenario: A collection containing datasets within a loaded scope is accepted
    Given the manifest also defines the collection "uk_us" containing "us_ofac" and "gb_hmt", which "sanctions" contains
    When the available catalog is refreshed
    Then the manifest is accepted

  Scenario: A collection containing another manifest `datasets` collection is accepted
    Given the manifest also defines the collection "everything" containing "full"
    When the available catalog is refreshed
    Then the manifest is accepted

  Scenario Outline: A query needing a collection before all its datasets are indexed gets a 503
    Given only the "blocklist" scope is indexed
    When I match with the dataset query <query>
    Then the response status is 503
    And the response names "sanctions" and "offshoreleaks" as not indexed yet

    Examples:
      | query                                  |
      | "full"                                 |
      | {"not": "full"}                        |
      | {"and": ["full", "#list.sanction"]}    |

  Scenario: The indexes are checked again before the 503
    Given the indexed catalog was built when only the "blocklist" scope was indexed
    And the "sanctions" and "offshoreleaks" indexes have joined the alias since
    When I match with the dataset query "full"
    Then the search is filtered by the datasets of "sanctions", "offshoreleaks" and "blocklist"

  Scenario: The default dataset gets a 503 until its datasets are indexed
    Given YENTE_DEFAULT_DATASET is "full"
    And only the "blocklist" scope is indexed
    When I match without "filters.datasets"
    Then the response status is 503
