Feature: Rejected manifests
  A manifest yente can't serve is rejected. yente doesn't start with a
  rejected manifest, and keeps the previous one when a refresh finds the
  manifest invalid.

  Scenario: A rejected manifest keeps the previous available catalog
    Given yente is running with an accepted manifest
    When a refresh finds the manifest invalid
    Then the previous available catalog is kept
    And the rejection is logged

  Scenario: A rejected manifest at startup stops yente from starting
    Given a manifest loading a scope that isn't in its catalog
    When yente starts
    Then it fails to start
