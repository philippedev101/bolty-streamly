# bolty-streamly

Streaming interface for the [bolty](https://github.com/philippedev101/bolty) Neo4j driver, built on [streamly](https://hackage.haskell.org/package/streamly-core).

## Why streaming?

bolty's standard `query` functions buffer the entire result set into a `Vector` before returning. For large result sets (millions of rows, graph traversals, data exports), this can use a lot of memory.

bolty-streamly pulls records in bounded batches via the Bolt protocol's `PULL` mechanism and exposes them as a `Stream m` (row-by-row or chunk-by-chunk), giving you constant-memory consumption regardless of result set size.

Each Bolt `PULL` batch is drained off the wire before yielding its records, which gives three important properties:

- **Bolt 4+ `qid` interleaving:** inside an explicit transaction, secondary queries can be run on the same `Connection` (or `Bolty :> es` action) between chunks or between rows while the outer stream stays open.
- **Clean early termination (`DISCARD`):** stopping a stream early (e.g. `Stream.take`) sends Bolt `DISCARD {n = -1}` instead of closing the TCP socket, so pooled connections remain healthy and reusable.
- **Full observability:** streaming queries fire `Config.queryLogger`, `Config.queryErrorLogger`, and `Config.notificationHandler` on completion, `DISCARD`, or errors.

## Quick start

```haskell
{-# LANGUAGE OverloadedStrings #-}

import           Control.Exception       (bracket)
import           Data.Default            (def)
import qualified Database.Bolty          as Bolt
import qualified Database.Bolty.Streamly as BoltS
import qualified Streamly.Data.Fold      as Fold
import qualified Streamly.Data.Stream    as Stream
import           Validation              (Validation(..))

main :: IO ()
main = do
  let cfg = def { Bolt.scheme = Bolt.Basic "neo4j" "password", Bolt.use_tls = False }
  case Bolt.validateConfig cfg of
    Failure errs -> error (show errs)
    Success vc ->
      bracket (Bolt.createPool vc Bolt.defaultPoolConfig) Bolt.destroyPool $ \pool -> do
        (count, _meta) <- BoltS.withPoolStream BoltS.defaultStreamOptions pool
          "MATCH (n:Person) RETURN n.name AS name" mempty $ \rs ->
            Stream.fold Fold.length (BoltS.rsRecords rs)
        putStrLn $ "Processed " <> show count <> " records"
```

## API overview

All high-level pool, routing, and session stream functions are polymorphic over `MonadIO m => Stream m ...` (plus `MonadCatch m` for `Stream.bracketIO`-backed streams), direct-connection `queryStream*` returns `IO (Stream m ...)` (polymorphic inner `m`), and `withBoltStream` works directly in any `Bolty :> es` `effectful` stack without requiring `IOE :> es`. Low-level `pullStream` runs in concrete `IO (Stream IO Record)`.

### Bracketed streaming (headers, chunks, `QueryMeta`, `DISCARD`)

When you need column names (`rsFields`), batch-level chunks (`rsChunks`), final `QueryMeta` / `QueryStats`, per-query `soFetchSize`, or deterministic `DISCARD` cleanup on early stop, exceptions, or `ExceptT`/`MaybeT` aborts:

```haskell
data StreamOptions = StreamOptions
  { soFetchSize :: !(Maybe Int64) -- ^ Override PULL batch size (> 0 or -1)
  }

data ResultStream m = ResultStream
  { rsFields  :: !(Vector Text)
  , rsChunks  :: !(Stream m (Vector Record))
  , rsRecords :: !(Stream m Record)
  }

withQueryStream   :: (MonadIO m, MonadMask m) => StreamOptions -> Connection  -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withBoltStream    :: (Bolty :> es)            => StreamOptions                -> Text -> HashMap Text Ps -> (ResultStream (Eff es) -> Eff es a) -> Eff es (a, QueryMeta)
withPoolStream    :: (MonadIO m, MonadMask m) => StreamOptions -> BoltPool    -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withRoutingStream :: (MonadIO m, MonadMask m) => StreamOptions -> RoutingPool -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withSessionStream :: (MonadIO m, MonadMask m) => StreamOptions -> Session     -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
```

Example: streaming rows in a pure `effectful` stack (`Bolty :> es, State Int :> es`, no `IOE :> es` needed) inside `withBoltReadTransaction`, decoding strictly with `decodeStream` and counting processed rows in `State`:

```haskell
{-# LANGUAGE OverloadedStrings #-}

import           Data.Int                     (Int64)
import qualified Database.Bolty               as Bolt
import qualified Database.Bolty.Streamly      as BoltS
import           Effectful                    (Eff, runEff, (:>))
import           Effectful.State.Static.Local (State, execState, modify)
import qualified Streamly.Data.Fold           as Fold
import qualified Streamly.Data.Stream         as Stream

streamIds :: (Bolt.Bolty :> es, State Int :> es) => Eff es ([Int64], Bolt.QueryMeta)
streamIds = Bolt.withBoltReadTransaction $
  BoltS.withBoltStream
    BoltS.defaultStreamOptions { BoltS.soFetchSize = Just 100 }
    "MATCH (p:Person) RETURN p.id AS id"
    mempty
    $ \rs -> do
        let decoded = BoltS.decodeStream (Bolt.field "id" Bolt.int64) (BoltS.rsFields rs) (BoltS.rsRecords rs)
        reverse <$> Stream.fold (Fold.foldlM' (\acc x -> modify @Int (+ 1) >> pure (x : acc)) (pure [])) decoded

runStreamIds :: Bolt.Connection -> IO Int
runStreamIds conn = runEff . execState (0 :: Int) . Bolt.runBolty conn $ fmap (const ()) streamIds
```

Users on `mtl` (`Database.Bolty.Mtl` / `ReaderT Connection`) can call `conn <- Mtl.askConnection` and pass `conn` to `withQueryStream` directly (which cleans up deterministically on `ExceptT`/`MaybeT` aborts via `generalBracket`).

### Composable & tolerant decoding (`Either DecodeError`)

Instead of aborting the whole stream on the first malformed row, use the `Either DecodeError` combinators or `*PAsEither` variants. Strict `decodeStream` and `decodeChunkStream` require only `MonadThrow m`, so they work inside pure `Bolty :> es` stacks as well as `IO` and `mtl`:

```haskell
decodeStreamEither      :: Monad m      => RowDecoder a -> Vector Text -> Stream m Record -> Stream m (Either DecodeError a)
decodeStream            :: MonadThrow m => RowDecoder a -> Vector Text -> Stream m Record -> Stream m a
decodeChunkStreamEither :: Monad m      => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Stream m (Vector (Either DecodeError a))
decodeChunkStream       :: MonadThrow m => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Stream m (Vector a)
```

### Pure stream entry points (`bracketIO`)

Streams from pool, routing, and session functions are ordinary values that acquire resources when consumption begins and release them when consumption finishes or errors:

- **Direct connection:** `queryStream`, `queryStreamP`, `queryStreamAs`, `queryStreamPAs`, `queryStreamPAsEither` (caller-owned `Connection`; use `withQueryStream` or `withBoltStream` when stopping early to guarantee `DISCARD` before reusing the connection)
- **Connection pool:** `poolStream`, `poolStreamP`, `poolStreamAs`, `poolStreamPAs`, `poolStreamPAsEither`, `poolChunkStreamP`
- **Routing pool:** `routingStream`, `routingStreamP`, `routingStreamAs`, `routingStreamPAs`, `routingStreamPAsEither` (forwards `rpRoutingDb` and invalidates routing tables on routing errors)
- **Session (causal consistency):** `sessionReadStream`, `sessionReadStreamP`, `sessionReadStreamAs`, `sessionReadStreamPAs`, `sessionReadStreamPAsEither`, `sessionWriteStream`, `sessionWriteStreamP`, `sessionWriteStreamAs`, `sessionWriteStreamPAs`, `sessionWriteStreamPAsEither`

**Early-stop caveat:** On early stop (including `Stream.take`, `Fold.one` / `Fold.head` on a single-row `CREATE ... RETURN`, or an exact-size `Stream.take n` that stops before polling EOF), unbracketed `Stream.bracketIO` streams (`poolStream*`, `routingStream*`, `session*Stream*`) defer `DISCARD` and connection release until garbage collection, and unbracketed `sessionWriteStream*` holds server write locks until GC and then rolls back instead of committing. Prefer `withPoolStream`, `withRoutingStream`, and `withSessionStream` whenever stopping early needs immediate `DISCARD` or deterministic commit.

### Batched streaming writes (`UNWIND`)

For constant-memory bulk ingestion from a stream into Neo4j:

```haskell
writeBatches  :: MonadIO m => Int -> Connection -> Text -> Text -> Stream m Ps -> m Int
writeBatchesP :: MonadIO m => Int -> Connection -> Text -> Text -> HashMap Text Ps -> Stream m Ps -> m Int
```

Example:

```haskell
written <- Bolt.withTransaction' pool $ \conn ->
  BoltS.writeBatches 500 conn
    "UNWIND $batch AS row CREATE (:Event {id: row})"
    "batch"
    eventStream
```

### Low-level: `pullStream`

If you manually sent a low-level auto-commit `RUN` via `Database.Bolty.Connection.requestRunStreamWithModeIO` and want to stream the `PULL` phase directly in `IO`:

```haskell
pullStream :: Connection -> IO (Stream IO Record)
```

## Naming convention

| Suffix | Meaning |
|---|---|
| *(none)* | No parameters, raw `Record` stream |
| `P` | With parameters (`HashMap Text Ps`) |
| `As` | Decoded via `RowDecoder a` (throws on error), no parameters |
| `PAs` | Decoded via `RowDecoder a` (throws on error), with parameters |
| `PAsEither` | Decoded via `RowDecoder a` as `Either DecodeError a`, with parameters |

## Upgrading from 0.2.x to 0.3.0

1. **`bolty 0.4.0.0` & `effectful-core`:** `bolty-streamly 0.3.0.0` requires `bolty >= 0.4.0.0 && < 0.5` and `effectful-core >= 2.3 && < 2.8`.
2. **`withBoltStream` generalized to `Bolty :> es`:** `withBoltStream` now works in any `Eff es` stack with `Bolty :> es` (no `IOE :> es` needed); existing `BoltM` callers continue to compile unchanged. `mtl` users can combine `Database.Bolty.Mtl.askConnection` with `withQueryStream`.
3. **`decodeStream` / `decodeChunkStream` require `MonadThrow m`:** Switched from `MonadIO m` to `MonadThrow m` so they compose inside pure `Bolty :> es` stacks without `IOE`. `IO`, `BoltM`, `BoltMtl`, and `ReaderT Connection IO` all have `MonadThrow` instances.
4. **Error propagation on `DISCARD`:** `withQueryStream` / `withBoltStream` / `withPoolStream` / `withRoutingStream` / `withSessionStream` now propagate real Bolt `DISCARD` failures (`TimeOut`, `IOException`, `ResponseErrorFailure`) on normal callback completion instead of wrapping them as `WrongMessageFormat`.

## Supported GHC & Neo4j versions

- **GHC:** 9.6.7, 9.8.4, 9.10.3, 9.12.3, 9.12.4
- **Neo4j (tested via BOLT 4.4 through 5.4):** Neo4j 4.4, Neo4j 5.26 LTS, and Neo4j 2026 CalVer

## Running tests

- **Unit tests (no Neo4j required):** `stack test bolty-streamly:bolty-streamly-test --flag bolty-streamly:dev` (runs pure and loopback mock-Bolt TCP tests).
- **Live Neo4j integration tests:** `stack test bolty-streamly:bolty-streamly-integration` connects to three Neo4j instances (default host `127.0.0.1`, credentials `neo4j` / `testpassword`, configurable via `NEO4J_HOST`, `NEO4J_PORT` defaulting to `7687` for Neo4j 5.26 LTS, `NEO4J_2026_PORT` defaulting to `7690` for Neo4j 2026 CalVer, and `NEO4J_44_PORT` defaulting to `7688` for Neo4j 4.4).

## License

Apache-2.0
