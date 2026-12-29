Feature: Matching keeps up with reindexing by another instance
  Several yente instances can share one search backend, e.g. for scalability
  or redundancy. Only one of them reindexes, usually a separate
  `yente reindex` process, so the others aren't told when an index joins or
  leaves the alias. Each instance caches its indexed catalog, and needs to
  find out when it's stale.

  How a stale indexed catalog is detected, and its limits: see
  plans/adr/0002-detect-stale-indexed-catalog-from-search.md.

  Scenario: Matching uses an index that joined the alias since the catalog was built
    Given the indexed catalog describes only the "alpha" index
    And a "beta" index has since joined the alias
    When I match
    Then the response contains matches from "beta"
    And the response "searched" lists "beta"

  Scenario: The request fails if the indexes change again
    Given each search runs against an index the indexed catalog doesn't describe
    When I match
    Then the search is repeated once
    And the response status is 503
    And the response doesn't contain results from the wrong catalog

  Scenario: A missing dataset triggers checking whether the indexed catalog needs rebuilding
    Given the indexed catalog was built before the "beta" index joined the alias
    When I match with the dataset query "beta"
    Then the search is filtered by the datasets of "beta"

  Scenario: A missing dataset is rejected if the indexes haven't changed
    Given the indexes behind the alias haven't changed since the indexed catalog was built
    When I match with the dataset query "nope"
    Then the response status is 422
    And the indexed catalog isn't rebuilt

  Scenario: The indexed catalog follows the available catalog
    Given the available catalog has been refreshed
    And the indexes behind the alias have changed since the indexed catalog was built
    When I match
    Then the dataset query is resolved against the indexes behind the alias now
