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
