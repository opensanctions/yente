## Coding hints

- In new test code, write bare asserts (`assert x == y`) and rely on pytest's assertion rewriting for failure output. Don't append the tested variable as a failure message (`assert x == y, x`) — some existing tests do this, but it's not the convention for new code.

## Features and architecture decisions

- `plans/features/*.feature` describe yente's behaviour in Gherkin, one feature per file.
- `plans/adr/` holds architecture decision records, numbered, one decision per file.

Before changing behaviour or design, read the features and ADRs that cover the area you're changing. When the change is done:

- Confirm it matches the relevant features and accepted ADRs, or say where it departs from them.
- Propose edits to features whose behaviour changed, and new scenarios for new behaviour. Keep scenarios to what a client or operator can observe; storage, caching and other mechanisms belong in ADRs or code.
- Propose a new ADR for a new architecture decision. Don't rewrite an accepted ADR to reflect a different decision: propose a new one that supersedes it, and mark the old one superseded.
