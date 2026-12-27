# Agent instructions

## What this project is

An in-process Rust library for workflow reliability. It coordinates multi-step business
workflows (sagas) between `icanact-core` actors and undoes completed steps when a later one
fails.

QA here is correctness testing: event ordering, restart recovery, duplicate delivery,
rollback, timeouts and storage failures. Tests run against temporary local stores and
in-memory actors.

## Project vocabulary

These words have specific meanings in this codebase:

| Term | Meaning here |
| --- | --- |
| Quarantine | Halt a workflow run whose outcome is uncertain until an operator reconciles it |
| Authority | Which component may record a run's final outcome, or which steps may fail it |
| Authenticated origin | An internal marker (`PublishOrigin::Resolver`) showing that the resolver published an event |
| Fence | A record that stops further work on a run |
| Eviction | Removing a settled or reconciled run from tracking |
| Payload | Serialized step input or output |
| Poison | A poisoned Rust lock, or a stored row that repeatedly fails to process |
| Injection | Simulating a storage or delivery failure in a test |

Older tests and docs say "adversarial", "forged" or "spoofed". They mean edge-case tests and
events published by a component that does not own that outcome.

## Writing findings, tests and subagent tasks

- Describe findings as correctness bugs: the event sequence, expected result and actual result.
- Name the actual condition. Prefer `non_resolver_terminal_is_rejected` to
  `spoofed_terminal_cannot_bypass_authority`, and `undeclared_step` to `rogue_step`.
- Use "edge case" or "fault regression" for new test suites, and "reproduction" for code that
  demonstrates a bug.
- Give subagents names and briefs that describe the behavior under test, such as
  `restart_recovery` or `step_ownership`.
- Keep existing public API names and stored formats, including `SagaQuarantined`.
- If you find a genuine security vulnerability, say so plainly.
