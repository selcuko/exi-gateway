# Repository rules

This file tells an agent how to work on the code in this repository. It does
not describe EXI's behavior.

## Authority

- [Governance](docs/governance.md) owns EXI's behavior, venue boundaries and
  consumer responsibilities. The [contract overview](docs/contract/overview.md)
  identifies the wire authority, and [versioning](docs/versioning.md) owns
  version declarations, bump rules, generated artifacts and release checks.
  Change those pages when behavior changes; do not restate their rules here.
- A governance page states intended behavior; code shows current behavior.
  When they disagree, report the drift; do not silently treat one as the other.
- [CONTRIBUTING.md](CONTRIBUTING.md) owns the contribution process: EMPs,
  sign-off, pull requests and test inputs.

## Code and documentation

- Run `make help` first; the Makefile is the command authority. Python runs
  through `uv run --locked`.
- Edit contract sources and regenerate through `make codegen`; never hand-edit
  generated outputs. Give every public service and RPC a concise Protobuf
  source comment.
- A behavior change updates the page that describes it in the same change.
  Follow the [writing guide](docs/writing.md); hand-written pages explain
  workflows, semantics and operations, and the descriptor generator owns the
  service and schema inventory.
- Code, comments, configuration and documentation state current behavior and
  its reason. They name no codename, date, ticket number or past state; Git,
  issues and pull requests keep those.
- Build only what a current requirement needs. Make the smallest change that
  does the job, keep one implementation of each rule, and keep venue logic in
  the venue's adapter.
- Tests use synthetic fixtures under `corpora/`. Never commit a real venue
  capture or anything taken from a venue account, and never let a test send a
  request to a venue.

## Issues and pull requests

- Follow [the authoring guide](CONTRIBUTING.md#writing-issues-and-pull-requests)
  and its linked templates for every issue, investigation and pull request,
  including CLI submissions. Apply it when working an existing issue.
- Challenge the premise before implementing. Follow the guide's rules for
  disagreements, investigation updates and review.
