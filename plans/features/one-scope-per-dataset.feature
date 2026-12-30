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

  # The manifest in contrib/dmz/manifest.yml, from the firewall deployment
  # docs: yente runs without internet access on a copy of the OpenSanctions
  # catalog and of the default collection's entities, fetched separately. The
  # catalog only supplies dataset metadata, and "offline" indexes all of
  # default's entities from the local file in one index.
  Scenario: Datasets with no entities to load aren't loaded
    Given a manifest that lists a catalog defining the collection "default" without selecting a resource
    And defines a collection "offline" containing "default", loaded from a local entities file
    When the available catalog is refreshed
    Then the manifest is accepted
    And only "offline" is indexed

  Scenario: A manifest `datasets` collection containing loaded scopes is accepted
    Given a manifest that loads "sanctions" and "offshoreleaks"
    And defines the collection "full" containing both, which isn't loaded itself
    When the available catalog is refreshed
    Then the manifest is accepted
    And "full" has no index of its own
    And each dataset is indexed only in "sanctions" or "offshoreleaks"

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
    And the index update deletes the "sanctions" index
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
    Then only the first instance indexes its scope
    And the second instance's manifest is rejected

  Scenario: A dataset in more than one snapshot is logged as an error
    Given the snapshots of two indexes behind the alias both contain "us_ofac"
    When the indexed catalog is built
    Then an error is logged
    And the first index's snapshot defines "us_ofac"
