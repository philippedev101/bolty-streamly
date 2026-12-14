# Changelog for `bolty-streamly`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to the
[Haskell Package Versioning Policy](https://pvp.haskell.org/).

## 0.4.0.0 - 2026-12-14

`bolty-streamly 0.4.0.0` upgrades to `bolty 0.5.0.0` and `packstream-bolt 0.2.0.0`, removes the 26 unbracketed `Stream.bracketIO` / bare stream entry points and low-level `pullStream` in favor of an exclusively deterministic bracketed streaming API, compiles `RowDecoder` column indices once per query across all stream decoders, and adds `TxConfig` / `TxOutcome` session streaming alongside pure `Bolty :> es` batched writes.

Under the hood, this release migrates internal wire helpers onto `Database.Bolty.Internal` (eliminating duplicated `RUN`, logging, and routing-invalidation code), validates `StreamOptions.soFetchSize` before acquiring pooled connections or starting transactions, runs chunk decoding purely in `Either DecodeError` once per batch, and closes the `acquireBeginWithRetry` checkout window before `BEGIN`.

### Breaking
- Upgraded to `bolty >= 0.5.0.0 && < 0.6` and `packstream-bolt >= 0.2.0.0 && < 0.3`, switched all parameter maps from `Data.HashMap.Lazy` to `Data.HashMap.Strict`, and removed `persist` from all Stack configurations.
- Removed the 26 unbracketed stream functions (`queryStream*`, `poolStream*`, `routingStream*`, `sessionReadStream*`, `sessionWriteStream*`) and low-level `pullStream`. Their `Stream.bracketIO` / unbracketed lifecycles deferred `DISCARD` and pool release to GC on early stop (risking pool deadlocks and silent write-transaction rollbacks on `Fold.one` or `Stream.take`), left bare connections stuck in `Streaming`, or required unstable internal `bolty` primitives; use `withQueryStream`, `withBoltStream`, `withPoolStream`, `withRoutingStream`, `withSessionStream`, `withSessionStreamConfig`, or `withSessionStreamOutcome` instead.
- Updated `decodeStreamEither` and `decodeChunkStreamEither` to compile `RowDecoder` once against `rsFields`, returning `Either DecodeError (Stream m (Either (Record, DecodeError) a))` and `Either DecodeError (Stream m (V.Vector (Either (Record, DecodeError) a)))` so schema-level errors (`MissingField`, `IndexOutOfBounds`) fail immediately even on zero-row results and per-row failures preserve the offending `Record`, matching `Database.Bolty.Decode.decodeRowsEither`.
- Updated `decodeStream` and `decodeChunkStream` to compile `RowDecoder` once against `rsFields` for O(1) per-column decoding, throwing schema-level errors immediately even when a query yields zero rows.

### Added
- `withSessionStreamConfig` for managed streaming transactions with full `TxConfig` options (`txMode`, `txTimeout`, `txMetadata`, `txBookmarks`, `txDatabase`, `txImpUser`), matching `Database.Bolty.withSessionTxConfig` (including database consistency validation and bookmark merging).
- `withSessionStreamOutcome` for single-attempt explicit-decision (`CommitTx` / `RollbackTx`) streaming transactions returning `TxOutcome (a, QueryMeta)`, propagating explicit server `COMMIT` rejections (`ResponseErrorFailure`, `ResponseErrorIgnored`) and `InvalidState` while classifying genuine wire or timeout `COMMIT` drops as `TxCommitUnconfirmed`, and performing single-shot pre-`BEGIN` routed failover on stale leaders or dropped sockets.
- Pure `effectful` batched write sinks `writeBoltBatches` and `writeBoltBatchesP` requiring only `(HasCallStack, Bolty :> es)` without `IOE :> es`, mirroring `withBoltStream`.

### Changed
- Migrated all internal `bolty` imports to `Database.Bolty.Internal` and deleted duplicated `requestRunStreamWithModeDbIO`, `fireStreamHooks`, and routing-error classification logic in favor of `bolty 0.5.0.0`'s `requestRunStreamWithModeDbIO`, `fireStreamLogger`, and `shouldInvalidateRouting`.
- `writeBatches` / `writeBatchesP` / `writeBoltBatches` / `writeBoltBatchesP` now fire `queryErrorLogger` when `batchSize <= 0`, matching `StreamOptions.soFetchSize` validation.

## 0.3.0.0 - 2026-12-11

`bolty-streamly 0.3.0.0` aligns with `bolty 0.4.0.0`'s static-dispatch `effectful` interface so streaming queries and strict row decoders compose directly inside pure `Bolty :> es` business logic without exposing `IOE`, wires `queryErrorLogger` across streaming failure paths so OpenTelemetry and structured logging capture streamed errors alongside regular queries, and brings cluster-routing database forwarding, routing-table invalidation, and pre-`BEGIN` session retries up to parity with `bolty`.

Under the hood, this release hardens monadic-abort (`ExceptT`/`MaybeT`) and async-exception cancellation safety across bracketed streams and wire pulls, propagates real `DISCARD` and caught `PULL` errors instead of masking them as `WrongMessageFormat`, eliminates transient heap retention and intermediate list allocations during batch streaming, and replaces compile-only unit checks with a loopback mock Bolt TCP test suite alongside multi-version Neo4j integration tests.

### Breaking
- Require `bolty >= 0.4.0.0 && < 0.5`, `effectful-core >= 2.3 && < 2.8`, and `base >= 4.18 && < 4.22`.
- Generalized `withBoltStream` from concrete `BoltM` to any `(HasCallStack, Bolty :> es)` effect stack (`Eff es`) without requiring `IOE :> es`, so application code can stream Neo4j results alongside other `effectful` effects while keeping arbitrary `IO` out of its type signature. Existing `BoltM` callers continue to work unchanged, and `mtl` users can pair `Database.Bolty.Mtl.askConnection` with `withQueryStream`.
- Changed `decodeStream` and `decodeChunkStream` constraints from `MonadIO m` to `MonadThrow m` so strict streaming decoders compose inside pure `Bolty :> es` stacks as well as `IO`, `MonadIO`, and `mtl` stacks.

### Added
- Wired `bolty`'s `queryErrorLogger` callback across all streaming error paths (`RUN`, `PULL`, normal-exit `DISCARD`, invalid `fetchSize`, and batched `UNWIND` writes) so streamed query failures appear in OpenTelemetry metrics, spans, and structured logs while suppressing noisy secondary error logs during exception/abort cleanup unwind.
- Added standalone Stack configurations and lockfiles for GHC 9.6.7, 9.8.4, 9.10.3, and 9.12.3 plus GitHub Actions CI verifying `-Weverything -Werror`, Haddock generation, `sdist`, and `.cabal` synchronization across all four compilers.

### Fixed
- **Monadic-abort and async-exception safety:** Switched `withQueryStream`, `withPoolStream`, `withRoutingStream`, and `withSessionStream` to `generalBracket` so early aborts in `ExceptT`/`MaybeT` deterministically send Bolt `DISCARD`, roll back open session transactions, and return pooled connections instead of leaking pool slots. Closed async-exception windows around connection checkout, batch completion, low-level `pullStream`, and session commits so thread cancellation cannot leak connections, send spurious `DISCARD` on already-closed cursors, or block on unnecessary network rollbacks.
- **Cluster routing and session resilience:** Forwarded `RoutingPool`'s target database (`rpRoutingDb`) on auto-commit routing streams (`withRoutingStream`, `routingStream*`) so multi-database clusters execute against the intended database; invalidated cached routing tables on stale-leader errors across `BEGIN`, `RUN`, `PULL`, `DISCARD`, and `COMMIT`; added pre-`BEGIN` stale-socket recovery and `RetryConfig` backoff to session streaming for both direct and routed sessions; unified session unwind rollback on non-logging `tryRollback` to match `bolty`.
- **Error fidelity and low-level `pullStream`:** Propagated real Bolt `DISCARD` failures (`TimeOut`, `IOException`, `NotALeader`, `DeadlockDetected`), `InvalidState` (when a caught interleaved query left the transaction `Failed`), and caught `PULL` errors on normal bracket exit instead of masking them with `WrongMessageFormat`. Isolated `queryLogger` from `notificationHandler` so a throwing logger cannot skip notifications. Stopped low-level `pullStream` from calling `RESET` on `RIgnored` inside an explicit transaction, validated `fetchSize` up front, and preserved `Disconnected` state on wire errors.
- **Memory efficiency and packaging:** Made cursor state updates strict so unevaluated thunks cannot pin a batch of records in heap after early `Stream.take`; switched record flattening to fusible `Stream.unfoldMany` over `Vector` without intermediate lists and simplified `writeBatchesP` onto `Stream.groupsOf`; split internal cursor and session modules into `other-modules` and tightened package bounds and compiler extensions.

## 0.2.0.0 - 2026-12-09

### Breaking
- Require `bolty >= 0.3.0.0 && < 0.4` and `packstream-bolt >= 0.1.1.0 && < 0.2`.
- Generalized stream functions from concrete `Stream IO` to polymorphic `MonadIO m => Stream m` (plus `MonadCatch m` for `Stream.bracketIO`-backed pool, routing, and session streams, via boot library `exceptions >= 0.10 && < 0.11`), enabling direct use in `IO`, `BoltM`, `ReaderT`/`RIO`, and `effectful` stacks.

### Added
- `StreamOptions` (`soFetchSize`) / `defaultStreamOptions` and `ResultStream m` (`rsFields`, `rsChunks`, `rsRecords`).
- Bracketed streaming entry points returning `(a, QueryMeta)` with deterministic `DISCARD` cleanup: `withQueryStream`, `withBoltStream`, `withPoolStream`, `withRoutingStream`, and `withSessionStream`.
- Composable and tolerant decoders: `decodeStreamEither`, `decodeStream`, `decodeChunkStreamEither`, `decodeChunkStream`, plus `*PAsEither` variants (`queryStreamPAsEither`, `poolStreamPAsEither`, `routingStreamPAsEither`, `sessionReadStreamPAsEither`, `sessionWriteStreamPAsEither`) and `poolChunkStreamP`.
- Constant-memory batched streaming writes via `UNWIND`: `writeBatches` and `writeBatchesP`.

### Fixed
- Drain each Bolt `PULL` batch off the wire before yielding records, enabling Bolt 4+ `qid` interleaved secondary queries inside explicit transactions and clean early termination via Bolt `DISCARD {n = -1}` instead of closing TCP sockets.
- Fire `Config.queryLogger` and `Config.notificationHandler` on streaming query completion (including after `DISCARD`).
- Forward `AccessMode` (e.g. `ReadAccess`) on auto-commit routing streams (`routingStream*`, `withRoutingStream`).
- Fix stream cleanup races, pool poisoning on errors, explicit transaction `Failed` state handling, bare `queryStream*` GC finalizer race, and exception cleanup on `ROLLBACK`.
- Added PVP bounds to test suites, moved `readme.md` and `changelog.md` to `extra-doc-files`, and fixed `-Weverything -Werror` warnings in integration tests.

## 0.1.0.2

- Bump bolty dependency bound to `>= 0.2.0.0 && < 0.3` (was `>= 0.1.1.0 && < 0.2`).
  Required by bolty 0.2.0.0's breaking changes: `Begin.mode` changed from `Char` to
  the new `AccessMode` type, and `AccessMode(..)` moved from `Database.Bolty.Routing`
  to the new `Database.Bolty.AccessMode` module (still re-exported from `Database.Bolty`).
- Internal: `sessionAcquire` now threads the `AccessMode` value directly into `Begin`
  instead of converting to a `Char` first. No behavioural change. Public API unchanged.

## 0.1.0.1

- Use `conn.fetchSize` instead of `defaultPull` for `PULL` batching and bump `bolty` lower bound to `>= 0.1.1.0`.

## 0.1.0.0

- Initial release
- Streamly Stream interface for bolty queries
- Lazy record-by-record consumption of Neo4j query results
- Connection pool, routing pool, and session streaming with automatic resource management via `bracketIO`
- Streams are composable values: store, pass, and combine them freely
- Typed decoding variants (`As` suffix) with `RowDecoder`
