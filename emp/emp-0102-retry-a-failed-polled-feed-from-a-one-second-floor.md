# EMP-0102: Retry a failed polled feed from a one-second floor

- **Status:** Accepted and landed
- **Issue:** #102 (fixes #19)
- **Implementation:** PR #88 (`983c42e`, merged at `09dd2f6`), [streams](../docs/implementation/streams.md)

## Problem and evidence

`PublicSupplementPoller` (`crates/exi-gateway/src/supplement.rs`) scheduled
each polled feed's next read before the poll. A failed read incremented the
failure counter while keeping that pre-poll deadline, so the retry arrived one
full interval later — five minutes for a `5m` feed, a day for a `1d` feed. A
data EXI successor whose first read of any polled feed failed transiently could
not reach rollout readiness inside the 60-second window.

## Decision

`FeedSchedule::settle` resets `next_due = now + backed_off(interval, consecutive_failures)`
on a failure, retrying from a one-second floor (`FAILURE_RETRY_FLOOR = 1s`)
and doubling per consecutive failure up to one hour (`MAX_FAILURE_BACKOFF = 3600s`,
12 doublings) regardless of the feed's interval. A success resets the failure
streak and rejoins the UTC cadence. EXI's own REST budget deferrals keep the
existing 1 s floor without incrementing the failure streak.

## Coverage, cost, and alternatives

- **Venue coverage:** Every public supplement feed across every venue; no per-venue
  cell is added, removed, or reclassified.
- **Contract and version effect:** None.
- **Cost:** One constant and ~10 lines on the failure path; at most six extra
  reads in the first minute of a failing feed, reaching hourly after 13
  failures (so a persistently failing `1d` feed is probed hourly rather than
  daily, still paced through `RestAuthority`).
- **Alternatives rejected:** A special-case short first retry followed by
  interval backoff adds a second branch (`min(interval, floor * 2^n)` agrees
  until crossing the interval), and an interval fraction (`interval / 64`) is
  still 22.5 minutes on a `1d` feed.
- **Evidence:** `crates/exi-gateway/tests/core_runtime.rs` verifies the 1 s
  floor, 2× and 4× backoff, and UTC cadence rejoin; `Verify` passed on
  `linux-x64` and `macos-arm64`.
