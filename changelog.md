# Changelog for `bolty-streamly`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to the
[Haskell Package Versioning Policy](https://pvp.haskell.org/).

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
- Streams are composable values — store, pass, and combine them freely
- Typed decoding variants (`As` suffix) with `RowDecoder`
