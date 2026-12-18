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

  Scenario: The request fails if the indexes keep changing
    Given every search runs against an index the indexed catalog doesn't describe
    When I match
    Then the search is repeated at most 2 times
    And the response status is 503
    And the response doesn't contain results from the wrong catalog

  Scenario: Concurrent requests rebuild an outdated catalog once
    Given two requests find the same indexed catalog outdated
    When both rebuild it
    Then the alias is listed and the snapshots read only once

  Scenario: The indexed catalog follows the available catalog
    Given the available catalog has been refreshed
    And the indexes behind the alias have changed since the indexed catalog was built
    When I match
    Then the dataset query is resolved against the indexes behind the alias now
