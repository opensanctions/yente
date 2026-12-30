Feature: Datasets indexed in more than one scope
  A deployment should load scopes that don't overlap, so that each dataset is
  indexed in one scope. Overlap is logged as a warning rather than rejected,
  because collections in a remote catalog change without the deployer changing
  the manifest: a dataset can be added to a second collection, or move from
  one collection to another. Rejecting the manifest would then stop index
  updates in every yente loading those collections, including ones whose
  collections were disjoint when they were deployed. The warning is logged
  until each dataset is indexed in one scope again.

  The indexed catalog is built from the snapshots of the indexes behind the
  alias, which all yente instances sharing the search backend see.

  Scenario Outline: A manifest with overlapping loaded scopes is accepted
    Given a manifest that loads <scopes>
    When the available catalog is refreshed
    Then the manifest is accepted
    And a warning is logged naming <dataset>
    And both scopes are indexed

    Examples:
      | scopes                                                   | dataset            |
      | "default" and "sanctions", from one catalog              | "sanctions"        |
      | "sanctions" and "crime", which share "us_ddtc_debarred"  | "us_ddtc_debarred" |

  Scenario: A leaf under two collections within one loaded scope is accepted
    Given a manifest that loads "default"
    And "us_ofac" is under both "sanctions" and "crime" within "default"
    When the available catalog is refreshed
    Then the manifest is accepted
    And no warning is logged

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

  # Like "pk_proscribed_persons", moved from "wanted" to "sanctions" in the
  # OpenSanctions catalog in November 2025.
  Scenario: A dataset moving to another loaded scope is in both until the old one is rebuilt
    Given a manifest that loads "sanctions" and "wanted"
    And "pk_proscribed_persons" is indexed in the "wanted" index
    And the remote catalog moves "pk_proscribed_persons" from "wanted" to "sanctions"
    When the index update rebuilds "sanctions"
    Then "pk_proscribed_persons" is in both indexes
    And a warning is logged naming "pk_proscribed_persons"
    When the index update rebuilds "wanted"
    Then "pk_proscribed_persons" is only in the "sanctions" index
    And no warning is logged

  Scenario: Changing the manifest to another scope containing indexed datasets
    Given the indexed catalog has "us_ofac" in the "sanctions" index
    When the manifest changes from loading "sanctions" to loading "default"
    And the index update runs
    Then "default" is indexed
    And the "sanctions" index is deleted

  Scenario: A dataset in more than one snapshot is logged as a warning
    Given the snapshots of two indexes behind the alias both contain "us_ofac"
    When the indexed catalog is built
    Then a warning is logged
    And the first index's snapshot defines "us_ofac"
    And a query for "us_ofac" searches both indexes

  # This is more about documenting the consequence than maintaining intended behaviour.
  Scenario: Two indexes disagree about the children of a collection
    Given the "default" index is first in index name order
    And it contains "sanctions" with children "us_ofac" and "gb_hmt"
    And the "sanctions" index was built after "eu_fsf" replaced "gb_hmt"
    When I match with the dataset query "sanctions"
    Then the search is filtered by "us_ofac" and "gb_hmt"
    And "us_ofac" is searched in both indexes
    And "eu_fsf" isn't selected
    And the response "searched" lists both "default" and "sanctions"
