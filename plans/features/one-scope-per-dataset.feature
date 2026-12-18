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
