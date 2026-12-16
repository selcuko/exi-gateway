# EMP archive

EXI modification proposals (EMPs) that are accepted and done. The process and
the authority rule live in
[governance](../docs/governance.md#emps-and-the-freeze); this page is the index
of the preserved records.

EMP numbers up to 0039 were assigned before this repository existed. Their
records are not kept here, and the rules they decided are stated in the pages
that own their subjects. A new EMP is a GitHub issue labelled `emp`, and it
takes the next number above 0039 and above every number in the tracker.

A preserved EMP is a historical decision record, not authority. The rule it
decided lives in the page that owns its subject; the file states what was
decided, why, and links the implementation. A superseded EMP keeps its file and
records its successor.

| EMP | Title | Status | Issue | Record |
| --- | --- | --- | --- | --- |
| 0102 | Retry a failed polled feed from a one-second floor | Accepted | #102 | [emp-0102-retry-a-failed-polled-feed-from-a-one-second-floor.md](emp-0102-retry-a-failed-polled-feed-from-a-one-second-floor.md) |
| 0103 | Keep a private queue's instruments as restart evidence | Accepted | #103 | [emp-0103-keep-a-private-queues-instruments-as-restart-evidence.md](emp-0103-keep-a-private-queues-instruments-as-restart-evidence.md) |
| 0104 | Report contract-refused fill rows and advance coverage | Accepted | #62 | [emp-0104-report-contract-refused-fill-rows-and-advance-coverage.md](emp-0104-report-contract-refused-fill-rows-and-advance-coverage.md) |
| 0117 | Count only inexpressible answers as refused, with failed and cancelled counted separately | Accepted | #120 | [emp-0117-count-only-inexpressible-answers-as-refused.md](emp-0117-count-only-inexpressible-answers-as-refused.md) |
| 0118 | A refused row names its instrument | Accepted | #123 | [emp-0118-a-refused-row-names-its-instrument.md](emp-0118-a-refused-row-names-its-instrument.md) |
| 0119 | Time-in-force values for RPI and GTD orders with their expiry | Accepted | #124 | [emp-0119-time-in-force-values-for-rpi-and-gtd-orders-with-their-expiry.md](emp-0119-time-in-force-values-for-rpi-and-gtd-orders-with-their-expiry.md) |
| 0120 | Seed the KuCoin spot book from the public full-depth snapshot | Accepted | #131 | [emp-0120-seed-the-kucoin-spot-book-from-the-public-full-depth-snapshot.md](emp-0120-seed-the-kucoin-spot-book-from-the-public-full-depth-snapshot.md) |
| 0121 | Express Coinbase's standard-margin formula as the venue's margin-terms source | Accepted | #132 | [emp-0121-express-coinbases-standard-margin-formula-as-the-venues-margin-terms-source.md](emp-0121-express-coinbases-standard-margin-formula-as-the-venues-margin-terms-source.md) |
| 0122 | Verify changes through the shared compile cache | Accepted | #113 | [emp-0122-verify-changes-through-the-shared-compile-cache.md](emp-0122-verify-changes-through-the-shared-compile-cache.md) |
| 0123 | A prompt order-only correction while a refused order row is held | Accepted | #134 | [emp-0123-a-prompt-order-only-correction-while-a-refused-order-row-is-held.md](emp-0123-a-prompt-order-only-correction-while-a-refused-order-row-is-held.md) |
| 0124 | Push a book view's snapshot without cloning the full raw book | Accepted | #141 | [emp-0124-push-a-book-views-snapshot-without-cloning-the-full-raw-book.md](emp-0124-push-a-book-views-snapshot-without-cloning-the-full-raw-book.md) |
| 0125 | Carry KuCoin's per-row sequence through the spot book join | Accepted | #148 | [emp-0125-carry-kucoins-per-row-sequence-through-the-spot-book-join.md](emp-0125-carry-kucoins-per-row-sequence-through-the-spot-book-join.md) |
| 0126 | Declare venue fills retention and name the instrument a past-cap window cannot cover | Accepted | #150 | [emp-0126-declare-venue-fills-retention-and-name-the-instrument-a-past-cap-window-cannot-cover.md](emp-0126-declare-venue-fills-retention-and-name-the-instrument-a-past-cap-window-cannot-cover.md) |
| 0127 | Validate a staged snapshot's header and read its coverage in place | Accepted | #151 | [emp-0127-validate-a-staged-snapshots-header-and-read-its-coverage-in-place.md](emp-0127-validate-a-staged-snapshots-header-and-read-its-coverage-in-place.md) |
| 0128 | Materialize a book snapshot from borrowed levels | Accepted | #178 | [emp-0128-materialize-a-book-snapshot-from-borrowed-levels.md](emp-0128-materialize-a-book-snapshot-from-borrowed-levels.md) |
