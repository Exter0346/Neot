# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). NEOT is alpha
software: minor versions may change interfaces and stored formats.

## [0.2.0] - 2026-12-28

A correction release. Several defects let future information, missing data, or unverified content
pass as valid results, so features, labels, replay results, caches, and locks produced with 0.1.x
should be rebuilt.

### Fixed: correctness

Events and time

- Times, orders, and row indexes must be built-in integers. A `NaN` or float receive time used to
  pass validation and could make an observed event usable at its exchange time, before it was
  received.
- `build_event` declares the measured delay between exchange and knowledge time instead of an age
  of zero, and an event cannot declare a smaller age than that delay, except for rounding down to
  whole milliseconds.
- An observed event received more than 60 seconds before its exchange time is rejected, and so are
  current nanoseconds mixed with a coarser unit in one event or stream.
- Decimal-text and integer sequences (`5`, `"5"`, `"05"`) are one sequence for ordering, duplicate
  detection, and gap detection.
- Snapshots and deltas of one book share one order, so equal timestamps follow the sequence.
- An event owns its payload; changing the original object no longer changes the event.
- Absurdly large integers, over-long sequences, and text with unpaired surrogates raise
  `ContractError` instead of an unrelated exception.

Order books, availability, and open interest

- An old snapshot can no longer roll a book back, a late event invalidates the book instead of
  raising, and a malformed event cannot leave the previous book ready. An event whose sequence
  proves its place is not late, whatever its exchange time.
- A venue that restarts its sequence numbers can be followed: an event with `reset_required` and
  without `gap_before` declares the restart to the book and to trade flow.
- The last applied delta may be delivered twice; the copy no longer invalidates the book.
- `sequence_verified` covers the whole chain since the last snapshot instead of the last delta.
- `row_excluded`, `FAIL` replay quality, and crossed or locked flags are honoured by book, flow,
  availability, open-interest, replay, and label code.
- `AvailabilityTracker` needs a complete snapshot before a book is ready, also at the start of a
  stream. Other channels recover with their next ready event.
- `OpenInterestWindow` is bound to one instrument and stream, uses only points known strictly
  before `as_of_ns`, and hides its value after a gap or an unavailable or invalid point until the
  next ready one. A gap no longer erases the history, so later events never change the answer for an
  earlier decision time.

Trade flow and panels

- Unavailable, unready, or excluded trades and broken sequences open a `FlowGap`. Windows that
  touch a gap are unavailable instead of partial. A late trade counts where it became known.
- `total_notional` is `None` when the contract multiplier is unknown (it used to count as 1), and
  inverse contracts use their own notional and VWAP formulas. Sums are exact decimals.
- Panel events known at or after the end of the range are dropped before any check between streams
  and before reconstruction, so they can no longer make a panel fail.
- The FLOW and L2 streams of a symbol must come from the same exchange and market type.

Replay and labels

- An isolated position loses at most its margin and entry fee, whatever the exit reason. The rest
  is reported in `Trade.absorbed_loss_usd` and totalled in `ReplayMetrics.absorbed_loss_usd`.
- Every mark of a timestamp is checked for liquidation, a liquidation fills at the worst of book,
  mark, and entry price and cannot book a profit, and the entry fee no longer moves the threshold.
- A hole in the quotes or marks of the held instrument invalidates the run even if both resume at
  the same instant, and so do quotes or marks that stop before the run ends. Events of other
  instruments no longer make an open position stale sooner.
- `END_OF_REPLAY` closes a position at the last event or signal of the run, also when its maximum
  holding time ends later.
- An event at 12:00 belongs to the second 12-hour block only. Ledgers reconcile within rounding
  error at the size of the account instead of a fixed `1e-8`.
- Labels and replay share one quote rule: only the last quote of a timestamp is executable.
  Quotes outside the label window cannot change a label or make it fail, and a hole inside it is an
  error, not `NO_HIT`.
- Domain-shift audits require one label definition, and paired audits require matching instruments
  and decision times.

Binance ingestion

- The WebSocket client selects the `/public` or `/market` route for each stream. The old default
  URL silently delivered no trades, mark prices, or funding.
- Partial-depth frames become complete snapshots; they used to be treated as deltas.
- Diff-depth deltas are linked by `pu`, because USD-M update IDs are not contiguous, and the first
  delta after a snapshot follows the documented rule `U <= lastUpdateId <= u`.
- One invalid item no longer rejects a whole all-market array, and a rejected event no longer makes
  later valid events late.
- Trades carry the USD-M contract multiplier, so flow notional is available.

Semantic coverage

- Two files count as duplicates only when every key field is known and their paths differ in no
  word that the key does not record, such as a side, a version, or a shard name. Other files with
  an equal key are kept and marked for an audit.
- Hours, `THHMM` times, ranges, partitions, coin-margined and dated contracts (`260925` or
  `25SEP26`), and one-month candles (`1M`, not `1m`) are told apart.

### Fixed: robustness and safety

Storage

- `DurableWriter` accepts nothing once `close` begins, counts a record as written only after its
  batch was synced and committed and as dropped otherwise, and never reports a session that lost one
  as `completed`.
- `RawArchive` recovers after a crash: it finishes pending compression, removes verified duplicates
  and its own temporary files, and moves a torn last record to a `.torn-*` file. Segment numbers
  above 9999 are found again.
- A damaged session manifest is kept aside and reported instead of being replaced silently.
- Atomic replaces wait a bounded time for a Windows reader and sync directories where possible.
- The credential check compares whole words of a key name. It covers more names and spellings, such
  as `apiKey`, `X-MBX-APIKEY`, `listenKey`, `cookie`, and `jwt`, and no longer refuses ordinary data
  such as `quote_token`, `next_page_token`, or `signature_valid`.

Caches and paths

- Cache staging survives a crash before its identity is written or inside an atomic write, and a
  rejected commit leaves it usable. Unlisted files and names that differ only in case are rejected.
- Configuration with object keys that are not strings raises `TypeError`; `{1: x}` and `{"1": x}`
  used to share one identity.
- A valid committed cache wins over leftover staging instead of failing, opening a transaction no
  longer deletes files of a running writer, and promotion waits for a Windows reader.
- Relative keys reject `CONIN$`, `CONOUT$`, superscript port names, unpaired surrogates, and names
  that are not NFC-normalized. On Windows a parent directory that another thread creates during the
  check is no longer reported as an escape.

Historical acquisition

- Gzip, bzip2, and xz streams are read to their verified end, and a tar must have its end marker.
  Archive limits apply while data is being decompressed. Member names must be portable and differ
  in more than case, and content must match the file name. A ZIP may hold nothing behind its end
  record and nothing that its directory does not list.
- A body shorter than `Content-Length` is retried, and an oversized one is cut off. Downloads resume
  only with a validator or a declared hash, and stay bound to their artifact and URL. The attempt
  limit counts only attempts in a row without progress.
- Redirects never step down from HTTPS, and sealed ranges are checked against the final URL and
  every date in the path and the URL.
- Content without a matching declared hash goes to `unverified_source`, never to `quality_source`.
- A finished quarantine file that is damaged or does not match the request is set aside and
  downloaded again, instead of failing every run until somebody deletes it.
- User info, query, and fragment of a URL no longer reach records, receipts, or error messages, and
  a store that cannot be created raises `PromotionError`.
- Artifacts whose names differ only in case no longer share a path, receipts are never overwritten,
  and threads no longer lose catalog entries.

Experiments

- An official opening is checked against the clock and accepted only in the sealed `openings_dir`,
  so it cannot be opened early or a second time from another directory or through a copy of the
  lock. The SHA256 sidecar of the marker is kept in `<openings_dir>-sidecars`, so emptying one of
  the two directories does not allow another opening. The marker records whether the system clock
  was used.
- Evidence records the evaluated roles and the hash of every opening. A lock, opening, or access
  fault produces an `INVALID_RUN` bundle instead of an exception.
- Locks, markers, and evidence appear complete or not at all, and an interrupted seal can be
  finished.

Live ingestion

- Reconnect delay starts again after a connection that lasted a minute, more than 1,000 failures in
  a row no longer end the client, and `stop()` interrupts the delay.
- A local clock that is behind the exchange, or is set back, no longer stops ingestion, stale
  markers, or open-interest polling. The events of one WebSocket stream leave the adapter in causal
  order.
- No malformed frame drops the connection. A refused subscription is reported and retried instead of
  being ignored, and a failing sink no longer ends stale detection.
- URLs without a host or with an invalid port, and symbols that are ASCII only after a case mapping,
  are rejected.

### Changed (breaking)

- Every event ID changes: it now covers the exchange, market type, and both symbols.
  `deterministic_event_id` takes them, and `source_order`, as arguments. The event schema is still
  `neot_causal_market/v2`.
- `CausalEvent`, `QualityFlags`, and `Provenance` mappings must have exactly the documented fields.
- `flow_ready` means that source sequences link every trade of a window to the one before it. It
  used to repeat `flow_available`.
- Stored formats: panel schema v3 (adds `flow_notional_available`, and source hashes do not depend
  on the order of the events), cache identity v2 (without row counts), acquisition catalog v2, and
  experiment protocol, opening, and evidence v2. Older files are rejected.
- `BinanceWebSocketClient.url` is a host only; a URL with a path raises `ValueError`.
- `OpenInterestWindow.observe` no longer raises for an invalid value; the window is unavailable
  instead. The point that ends a gap no longer has to be marked `snapshot_complete`.
- Replay rejects inverse and unknown markets and short or leveraged spot with
  `UnsupportedMarketError`, and rejects a margin fraction that leaves no equity for the entry fee.
  Labels support only linear futures.
- `Trade` has a new field, `absorbed_loss_usd`, before `net_pnl_usd`, and `FlowWindow` has one,
  `ready`, after `available`. Both shift positional arguments.
- `ReplayMetrics.win_rate` and `after_cost_expectancy_bps` are `None` without trades, and label flip
  rates are `None` without perturbations.
- `PassageOutcome.AMBIGUOUS` is removed: one quote cannot pay both sides.
- `open_official` and `authorize_access` no longer take `openings_root`, and
  `build_evidence_bundle` requires `evaluated_roles`.
- `quality_key` is `None` for unverified content, and quarantine and quality paths contain a digest
  of the artifact identity.
- Lower archive defaults: 100,000 members and 64 GiB. The expansion ratio stays at 1000 and applies
  beyond `AuditPolicy.ratio_exempt_bytes`, 64 MiB. A download is limited to 16 GiB.
- The default journal channels are `events`, `decisions`, `orders`, `fills`, `trades`,
  `market_raw`, and `health`. Pass `StorageConfig(channels=...)` for others.
- Semantic coverage has no more rules for two source names of the private corpus, and it no longer
  assumes a 15-minute interval for Kraken analytics files that do not name one.
- The unused `data` extra is removed.

### Added

- `FlowGap` and `FlowReconstruction.gaps`, `normalize_sequence`, `state_key`,
  `CausalEvent.rejected_by_quality`, `MAX_CLOCK_SKEW_NS`, `ORDER_BOOK_CHANNELS`, and
  `baseline_tolerance_ms` for open-interest changes.
- `observe_quote`, `QuoteObservation`, `is_stream_lost`, and `require_linear_market`, shared by
  replay and labels.
- `StorageRecordError`, `StorageReplaceError`, `DownloadStorageError`, and `StorePathError`, and the
  file primitives `replace_file`, `publish_file`, and `fsync_directory` in `neot.storage`.
- `AuditPolicy.extra_zip_suffixes` and `extra_markup_suffixes`, and `DownloadResult.replaced`.
- `RetryPolicy.maximum_bytes`, `BackoffPolicy.reset_after_seconds`, `max_clock_skew_ns`, and
  counters for rejected items and markers, refused subscriptions, and sink errors.
- `BinanceSubscriptionError` and `BinanceEventAdapter.stale_marker`.
- `ExperimentProtocol.exact_directories` and `environment`, `capture_environment`, and
  `load_locked_protocol(verify=False)` to record a failed run.
- Audit support for bzip2 and xz archives and a `verification` level for every catalog entry.
- [Execution replay](docs/execution_replay.md) documentation, and recorded public Binance frames as
  test fixtures.

### Known limitations

- A flow window that closed before a gap became known keeps its values.
- An event whose times are all in milliseconds is accepted as an event of 1970.
- Diff-depth streams need a REST snapshot supplied by the caller after every gap.
- The journal, the raw archive, the acquisition catalog, and cache staging have no lock between
  processes.
- An experiment lock has no external anchor against someone who can replace its files.
- Replay models no funding, queue position, latency, or market impact.

## [0.1.1] - 2026-10-06

Contract corrections; see the [validation record](PORTFOLIO_V0_1_1_VALIDATION.md).

## [0.1.0] - 2026-10-04

First portfolio edition; see the [validation report](VALIDATION_REPORT.md).
