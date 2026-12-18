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
