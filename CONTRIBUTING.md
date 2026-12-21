# Contributing

Thank you for helping. This page says how a change gets into EXI.

## Start with an issue when the change is large

A change to the contract, to behavior across venues, to a capability, to EXI's
compile or runtime cost, or to the change process itself starts as an EMP: an
issue labelled `emp` that states the problem, its evidence and the proposed
change. [Governance](docs/governance.md#emps-and-the-freeze) says what an EMP
contains and how it is judged. A defect fix whose expected behavior the
venue's documentation or the governance page already states needs no EMP.

## Sign off your commits

EXI uses the [Developer Certificate of Origin 1.1](https://developercertificate.org/).
By adding a `Signed-off-by` line to a commit, you certify what it says: that
you wrote the change or otherwise have the right to submit it under the
project's licenses. Sign off with:

```bash
git commit -s
```

The line must name the commit's author. `make dco BASE=origin/main` checks every
commit of your branch.

## Open a pull request

Open pull requests against `main`. Before you do, run:

```bash
make lint test
```

GitHub Actions verifies pull requests and pushes to `main` with the gates
each change's inputs select, and one `Required` job aggregates them with the
sign-off check, so a documentation-only change skips the Rust build. A
compiling job runs under the runner host's shared compile cache; a pull request
from another repository runs the same gates without it. Maintainers still run
the capture tiers when a change needs real-capture
evidence and comment the result on the pull request.
[Development](docs/operations/development.md) lists the prerequisites and every
target.

A behavior change updates the documentation page that describes it in the same
pull request.

## Generated files

Files under `crates/exi-contract/generated/`, `contract-version.txt` and the
SDK under `python/src/` are generated. Change them only through `make codegen`,
after changing their sources: the Protobuf files, the version in `Cargo.toml`,
or the Rust code the SDK inputs are exported from.

## Test inputs

Never commit a real venue capture, and never commit anything taken from a
venue account. A test that needs venue input uses a synthetic fixture under
`corpora/`, written from the venue's public documentation; see
[corpora/README.md](corpora/README.md). A change that needs evidence from real
captures is judged by the maintainer, who runs the capture tiers and links the
result in the pull request.

## License

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed under the Apache License, Version 2.0 and the MIT license,
without any additional terms or conditions.

## Writing issues and pull requests

Use the [issue template](.github/ISSUE_TEMPLATE/issue.md), [investigation comment](.github/INVESTIGATION.md)
and [pull request template](.github/PULL_REQUEST_TEMPLATE.md) in the web interface and from the CLI.
Read the prompts in the Markdown source. Keep answers proportional to the
work. Omit inapplicable sections, but state material unknowns. Reviewers
check the substance even when a short answer covers several prompts.

### Describe the concern

Pick exactly one `intent/` label for every new issue. It describes why the
author opened the issue. Maintainers apply the stated
intent if a reporter lacks label access. Reviewers check for a single intent
alongside any EMP or other labels.

| Label | Use when |
| --- | --- |
| `intent/observation` | Something unexpected caught your attention. |
| `intent/complaint` | An experience is unsatisfactory, even if the behavior is intentional. |
| `intent/question` | You want an explanation. |
| `intent/exploration` | You want to know whether a direction is worth pursuing. |
| `intent/proposal` | You have a specific change for others to evaluate. |
| `intent/defect` | Evidence shows a violation of a cited requirement. |

State only what the evidence supports in the title. Keep the reporter's
experience separate from the explanation. A complaint or question can stand
on its own. Attribute expectations and cite the source of each requirement.
Mark proposed success criteria and remedies as suggestions, with reasons and
limits. Put possible causes under hypotheses and include contrary evidence.

For example, “Two requests returned the same value” leaves open whether the
value changed upstream. “Fix the stale cache” assumes both a fault and a
cause. A useful follow-up asks whether the source changed between requests.

### Work an assigned issue

Assignment authorizes investigation and implementation within scope for
every intent. Proceed without asking for routine permission. Challenge the
premise, including whether the reported behavior is wrong, whether the
expectation is justified and whether a change is worth its cost. Consider
doing nothing. If the premise fails, give evidence and recommend closure
without a patch. Leave the closure decision to the operator.

Pause implementation and PR submission if you dispute the premise, cause,
desired outcome, scope or need for change, or would pursue a materially
different solution. Record the disagreement on the issue. Investigate further as useful.
Present both positions, evidence, trade-offs and your recommendation to the
operator. Wait for explicit agreement, then record the agreed direction on
the issue before proceeding. Routine implementation choices remain yours.

Keep the [EMP and freeze rules](docs/governance.md#emps-and-the-freeze)
in force. Assignment cannot ratify a proposal or waive review evidence.
Use public references and synthetic examples. Never publish account data,
private infrastructure details or real captures.

### Leave a usable record

Post an investigation comment at meaningful milestones, including discoveries,
disagreements, blockers and handoffs, and at least once per hour of active
work on the issue. Record progress even when inconclusive. End unfinished
sessions with a handoff. Link earlier comments to avoid repeating them.
Correct a finding in a new comment that links the original, explains the
error and supplies replacement evidence. Preserve the original.

Give another worker enough context to check each material finding without
starting over. For a source reading, a revision, file, lines and explanation
may suffice. For a benchmark, include the workload, baseline, conditions,
method, sample count, units, spread and limitations. Distinguish what ran
from what you expect would happen. Keep secrets and sensitive data out.

Name the basis of each material finding. Use evidence strong enough for the
decision. For estimates and approximations, give inputs, assumptions, method
and meaningful uncertainty. Avoid false precision.

| Basis | What to supply |
| --- | --- |
| Observed | A direct reading or measurement and its conditions. |
| Derived | A deterministic calculation from identified inputs. |
| Approximated | A simplified model and what it leaves out. |
| Estimated | A projection, assumptions and a range where possible. |
| Reasoned | The argument connecting cited facts to a conclusion. |
| Hypothesized | A possible explanation and what could distinguish it from alternatives. |
| Unverified | The source of an inherited claim and what is missing. |

For example, in a synthetic benchmark, **observed** elapsed times of 80 ms
and 100 ms give a **derived** 25% increase relative to 80 ms. With one run
each, a persistent slowdown is **unverified**. Contention is **hypothesized**
until evidence distinguishes it from other causes.

Trust a well-documented investigation within its stated conditions. Judge
whether age, changes to the code or environment, contrary evidence or the
stakes affect its applicability. Repeat work only when a requirement calls
for it or you have a concrete reason to doubt the evidence or its relevance.

### Explain the decision

Use the pull request to make the case for the change. Link every issue
it addresses. Reconcile each issue with the findings and link the investigation and any agreement. Show
how the chosen change meets the established need. Address alternatives,
including no change, and identify remaining weaknesses. Tie each claim to
specific checks or reasoning. Report gaps, credible failure modes, operational
effects and recovery even when all checks pass.

### Example of an unfinished investigation

Suppose a reporter saw the same value twice and suspects a stale cache.
A worker could leave this comment using synthetic evidence.

> **Question.** Did the cache return an old value?
>
> **Context and method.** Compared both request IDs in the attached synthetic
> trace with the corresponding upstream replies.
>
> **Observed.** Both cache lookups missed. Both upstream replies contained
> the same value. The trace covers only these two requests.
>
> **Reasoned.** Neither response came from this cache. Whether the upstream
> source should have changed remains **unverified**.
>
> **Disagreement and handoff.** The report suggests invalidating the cache.
> That would add work without affecting either miss. I recommend leaving it
> alone and checking the source update schedule. Implementation is paused
> pending operator agreement. The trace lacks source timestamps.
