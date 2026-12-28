# Architecture

NEOT uses a `src`-layout package and a narrow causal data contract shared by ingestion,
reconstruction, replay, and labeling.

## Layers

1. **Acquisition and ingestion** obtain public bytes/events through injectable REST, WebSocket,
   and HTTP transports. Historical artifacts remain quarantined until validation and promotion.
2. **Canonical events** normalize identity, timestamps, channel state, quality, and provenance.
   Availability and feature readiness are represented separately.
3. **State reconstruction** deduplicates FLOW, replays snapshot/delta L2 state, and binds caches to
   content/configuration/code identity.
4. **Causal panel** emits a fixed `symbol x decision_time` population using only prefix data and a
   frozen feature whitelist.
5. **Execution replay** separates causal signal intent, execution assumptions, risk sizing, and
   accounting.
6. **Executable labels** reuse Replay's quotes, fees, and slippage instead of inventing a second
   market model.
7. **Experiment integrity** freezes manifests, allocations, configuration, official openings,
   and resulting evidence.

## Dependency direction

```text
contracts <- ingestion
contracts <- FLOW/L2 reconstruction <- causal panel
contracts <- replay <- labels
storage/acquisition -> canonicalization boundary
path safety/atomic files <- provenance/lock/evidence -> experiment applications
```

The core package does not contain trading models. Nothing in an acquisition, reconstruction, or
integrity module may infer a signal or inspect future labels.

## Canonical modules

- `neot.data.semantic_coverage`: semantic identities and deterministic novelty selection.
- `neot.storage`: durable raw archive and writer primitives.
- `neot.data.contracts`, `neot.data.canonical_events`: typed causal event schema and ordering.
- `neot.features.availability`: stale/gap/reset/readiness state.
- `neot.simulation.replay`: deterministic execution, risk, and accounting.
- `neot.labels`: executable terminal/first-passage labels and stability audits.
- `neot.data.acquisition`: quarantine, verification, audit, promotion, and catalog.
- `neot.data.causal_flow`, `neot.data.causal_l2`: historical state reconstruction.
- `neot.data.cache_identity`: content-bound cache receipts and restart behavior.
- `neot.data.causal_panel`: bounded fixed-population feature integration.
- `neot.ingestion`: public Binance REST/WebSocket adapters.
- `neot.experiments`: immutable protocol, provenance, and evidence primitives.

## Storage guarantees

- A record that `DurableWriter.emit` accepts ends up in exactly one of two manifest counters.
  `records_written` counts it after the journal was synced and the ledger committed;
  `dropped_records` counts it otherwise, together with records refused because the queue was full.
  A session that lost an accepted record never ends as `completed`.
- Records are synced in batches of up to 1,000, or every `flush_interval_seconds`. If a sync or a
  commit fails, the whole batch counts as dropped, because nothing proves which part of it reached
  the disk. Some of it may be there, so `records_written` can be too low after a failure, never too
  high.
- A record that is not valid JSON or does not fit the queue is refused: `emit` returns `False`, or
  raises `StorageRecordError` or `StorageBackpressureError` if the record is critical. Once `close`
  begins, every call raises `StorageClosedError`.
- The default channels are `events`, `decisions`, `orders`, `fills`, `trades`, `market_raw`, and
  `health`; `StorageConfig(channels=...)` replaces them. Only `trades` has a fixed record shape,
  because it also fills the SQLite ledger.
- `RawArchive` recovers from a crash when it is reopened: it removes its own temporary files,
  finishes pending compression, drops a raw segment only after comparing it with its gzip, and
  moves a torn last record to a `.torn-*` side file and reports the archive as unhealthy. Raw and
  compressed copies that differ are both kept, and opening fails.
- JSON state is replaced atomically. On Windows a reader that holds the file delays the replace
  for a bounded time, then `StorageReplaceError` is raised. Directory entries are synced where the
  platform allows it, which excludes Windows.
- Records, checkpoints, reports, manifests, and the session configuration may not contain a
  credential-like key at any depth. The call raises `StorageIntegrityError`, also for a record that
  is not critical, and stores nothing; values are not redacted, because that would hide the leak.
  A key is split into words at punctuation and capital letters, and a trailing number and a plural
  `s` are ignored. It is refused when it ends with a credential name: `api_key`, `access_key`,
  `secret`, `secret_key`, `private_key`, `listen_key`, `password`, `passwd`, `pwd`, `passphrase`,
  `mnemonic`, `seed_phrase`, `credential`, `signature`, `authorization`, `bearer`, `cookie`, `jwt`,
  or `access_`, `api_`, `auth_`, `bearer_`, `bot_`, `id_`, `oauth_`, `refresh_`, `security_`, or
  `session_token`, with or without the separator. `token` is refused only as the whole key. So
  `X-MBX-APIKEY` and `listenKey` are refused, while `quote_token`, `next_page_token`, and
  `signature_valid` are ordinary data.
- This check is best effort. It does not find a secret stored under another name, in a key that
  runs words together, such as `mypassword`, or inside a text value.
- One process owns a session directory or an archive; there is no lock between processes.

## Deliberate exclusions

Models, private features, exchange credentials, portfolio strategies, order placement, private
datasets, and experiment results are outside this portfolio edition.
