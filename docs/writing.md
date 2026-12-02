# Writing documentation

EXI's documentation should sound like one engineer explaining the system to
another. Keep the technical depth. Remove the machine-written voice.

This guide governs hand-written, reader-facing prose under `docs/`. It governs
language and presentation, not system behavior. Technical meaning belongs to
the page that owns the subject; [governance](governance.md) owns EXI's
behavior.

Generated references and retained evidence have different jobs. Keep generated
pages compact and factual, and do not rewrite a historical evidence record just
to match this guide.

## Write for the reader

Start with the fact, task, or problem the reader came to understand. Explain the
idea before introducing implementation names. Use concrete subjects and active
verbs: say which service reads a value, which check rejects it, and where the
result is stored.

Prefer a few connected paragraphs over a wall of rules. Use a list when the
items are genuinely parallel, a table when the reader needs to compare them,
and a diagram when shape or sequence is easier to see than to describe. Explain
what a diagram shows in the surrounding text; the image is not a substitute for
the explanation.

Give an important refusal once, where it matters. Do not surround every normal
path with defensive warnings or repeat that the system “never silently” does
something. State the actual failure instead: the command returns `unavailable`,
the plan is rejected, or the existing publication stays active.

State the rule itself. Do not cite a decision code, ruling number, phase, stage
or task number (“per S5”, “decision Z5”, “stage 3”) as the reason or the name of
a behavior; a code sends the reader to look for a record instead of telling
them the fact. Name a behavior by what it does. When the code uses a coded
identifier, give the descriptive name and mention the identifier once where it
matters, for example a table name.

## Use ordinary English

Use the repository's domain terms when they carry a defined meaning. Do not
invent compound jargon to make an ordinary relationship sound formal. Words
such as *authority*, *evidence*, *state*, and *proof* are useful when they name
real EXI concepts; they should not decorate every sentence.

Avoid stock machine-written shapes:

| Instead of | Write |
| --- | --- |
| “The settlement surface answers the question of whether the order was accepted.” | “EXI reports whether the venue accepted the order.” |
| “This is not merely a cache; it is an authority boundary.” | “The cache is disposable. Postgres holds the durable record.” |
| “The state-bound restore pathway re-establishes operational truth.” | “Restore reads the last durable state and rebuilds the working view.” |
| “The system fails visibly rather than silently substituting an authority.” | Name the failure and the value or source that was refused. |
| Three short slogans with matching grammar | One natural paragraph that explains cause and effect. |

Mix sentence lengths. Contractions are fine when they sound natural. Do not use
legalistic rhythm merely to make prose seem precise. A reader should not have to
decode a sentence that can be split into two.

## Preserve technical truth

Plain English does not mean approximate English.

- Keep canonical names, units, states, and wire values exact.
- Distinguish the governing rule, current implementation, operator evidence,
  and known gaps when they differ.
- Link the governing source near the first claim that depends on it. Do not
  repeat the same precedence disclaimer in every section.
- Use exact strings or `Decimal` arithmetic for worked financial examples.
  Mark synthetic inputs clearly and never present them as live values.
- Say what is implemented now. Do not turn an intention, fallback, or nearby
  component into a claim about current behavior.
- Keep commands copyable. State prerequisites, the expected result, and any
  consequential failure or rollback step that the operator actually needs.

Normative documents may use `must`, `shall`, and formal definitions where the
meaning requires them. Guides and explanations should not imitate normative
language simply because they describe a strict system.

## Match the page to its job

- A **quickstart** gets the reader to one safe, useful result and then points to
  deeper material.
- A **guide** explains a workflow, including why its steps occur in that order.
- A **concept chapter** builds a mental model before cataloguing implementation
  details.
- An **implementation chapter** names the real modules and states where code
  agrees with or departs from the governing model.
- An **operations procedure** uses exact targets and commands. It does not hide
  a required safety step inside background prose.
- A **reference page** is compact and searchable. It does not try to teach the
  whole subsystem.

## Review the prose

Before merging a substantial documentation change, read the rendered page from
top to bottom and ask:

1. Can a reader tell what this page is for from its opening paragraph?
2. Does each paragraph add a fact, explanation, example, or necessary warning?
3. Are the actors and actions concrete?
4. Did we explain cause and sequence before presenting a rule inventory?
5. Are domain terms defined or linked, and is invented jargon gone?
6. Are technical claims tied to the right authority without repeated caveats?
7. Do examples preserve exact values and units?
8. Would an engineer say this aloud without sounding like a policy generator?

The documentation build checks links, generated material, and rendering. It
cannot judge voice. Language review stays a normal part of pull-request review;
there is no prose linter or banned-word gate.

Changes to this guide use the same reviewed pull-request process as the rest of
the documentation. Domain-specific rules may add technical requirements, but
they should point here instead of maintaining a second house style.

## Keep documentation current

The agent changing a behavior updates its documentation in the same task. This
includes explanations, examples, diagrams, and semantic descriptions used by
generators. A reviewer should not have to write a second account of the
change.

Find affected pages through existing source links, component names, route and
table names, and semantic records beside the implementation. Read the surrounding
explanation before editing. A route can keep its method and schema while its
side effects, timing, consumers, or recovery change. Regenerating the contract
reference will not update that explanation. Add a small topic/source list only when finding
the relevant pages actually needs one.

Generate facts that have a maintained machine-readable source: routes and
contracts, catalog structure, declared policy values, and source identity.
Keep each value in that source and render it where needed. Semantic descriptions
explain what the structure cannot, such as what a row represents or why an
operation has several steps. The coding agent maintains those descriptions
beside the relevant implementation. Generated pages remain untracked and are
rebuilt through Make.

Each handbook should explain its subject without requiring a code lookup.
Organize chapters for that service's readers, explain shared behavior once,
and put exceptions near the affected route or object. Shared conventions do
not require identical chapter order or boilerplate fields on every page.

The site follows `main`, and each release keeps an immutable snapshot,
selected through the version chooser. Inspect the rendered pages after
meaningful edits. Keep source-derived facts separate from deployed
observations: observations name their target and collection time.

Documentation coverage, prose, and freshness findings are advisory. They do
not block application work or publication of an otherwise valid site. Keep
upkeep small: no additional approval step, background watcher, prose linter, or
separate enforcement framework.

Report actual generation, build, or upload failures accurately. A failed
publication leaves the previous artifact active; report that the new revision
was not published. Existing contract compatibility and package correctness
checks retain their separate purpose.
