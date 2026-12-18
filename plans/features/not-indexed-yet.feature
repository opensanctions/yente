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
