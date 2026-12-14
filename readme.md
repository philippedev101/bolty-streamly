# bolty-streamly

Streaming interface for the [bolty](https://github.com/philippedev101/bolty) Neo4j driver, built on [streamly](https://hackage.haskell.org/package/streamly-core).

## Why streaming?

`bolty`'s standard `query` functions buffer the entire result set into a `Vector` before returning. For large result sets (millions of rows, graph traversals, data exports), this can use a lot of memory.

`bolty-streamly` pulls records in bounded batches via the Bolt protocol's `PULL` mechanism and exposes them as a `Stream m` (row-by-row or chunk-by-chunk), giving you constant-memory consumption regardless of result set size.

Every streaming entry point is bracketed around the underlying Bolt cursor (and pooled connection or session transaction), giving four properties:

- **Deterministic cleanup (`DISCARD`):** stopping early (e.g. `Stream.take` or `Fold.one`), runtime exceptions, and monadic aborts (`ExceptT`/`MaybeT`, `Effectful.Error.Static`) deterministically send Bolt `DISCARD {n = -1}` and return pooled connections immediately rather than deferring cleanup to garbage collection.
- **Bolt 4+ `qid` interleaving:** each Bolt `PULL` batch is drained off the wire before yielding records, so inside an explicit transaction secondary queries can be run on the same `Connection` (or `Bolty :> es` action) between chunks or between rows while the outer stream stays open.
- **Compiled O(1) decoding:** `decodeStream`, `decodeStreamEither`, `decodeChunkStream`, and `decodeChunkStreamEither` compile `RowDecoder` column indices once against `rsFields` and fail fast on missing columns even on zero-row results.
- **Full observability:** streaming queries and batched writes fire `Config.queryLogger`, `Config.queryErrorLogger`, and `Config.notificationHandler` on completion, `DISCARD`, or errors.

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

### Bracketed streaming (headers, chunks, `QueryMeta`, `DISCARD`)

All bracketed functions expose column headers (`rsFields`), batch-level chunks (`rsChunks`), row-level records (`rsRecords`), and final `QueryMeta` / `QueryStats`, accept per-query `StreamOptions`, and deterministically send `DISCARD` on early stop, exceptions, or monadic aborts:

```haskell
data StreamOptions = StreamOptions
  { soFetchSize :: !(Maybe Int64) -- ^ Override PULL batch size (> 0 or -1)
  }

data ResultStream m = ResultStream
  { rsFields  :: !(Vector Text)
  , rsChunks  :: !(Stream m (Vector Record))
  , rsRecords :: !(Stream m Record)
  }

withQueryStream          :: (MonadIO m, MonadMask m) => StreamOptions -> Connection  -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withBoltStream           :: (Bolty :> es)            => StreamOptions                -> Text -> HashMap Text Ps -> (ResultStream (Eff es) -> Eff es a) -> Eff es (a, QueryMeta)
withPoolStream           :: (MonadIO m, MonadMask m) => StreamOptions -> BoltPool    -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withRoutingStream        :: (MonadIO m, MonadMask m) => StreamOptions -> RoutingPool -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withSessionStream        :: (MonadIO m, MonadMask m) => StreamOptions -> Session     -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withSessionStreamConfig  :: (MonadIO m, MonadMask m) => StreamOptions -> Session     -> TxConfig   -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withSessionStreamOutcome :: (MonadIO m, MonadMask m) => StreamOptions -> Session     -> TxConfig   -> Text -> HashMap Text Ps -> (ResultStream m -> m (a, TxDecision)) -> m (TxOutcome (a, QueryMeta))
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

### Compiled strict & tolerant decoding

All four decoders compile `RowDecoder` column indices once against `rsFields`, catching schema mismatches (`MissingField`, `IndexOutOfBounds`) immediately even on zero-row results and decoding each row in O(1). Strict `decodeStream` and `decodeChunkStream` require only `MonadThrow m` (composing inside pure `Bolty :> es` stacks without `IOE`), while tolerant `decodeStreamEither` and `decodeChunkStreamEither` return schema errors in the outer `Either DecodeError` and pair per-row decode failures with the offending `Record` (matching `Database.Bolty.Decode.decodeRowsEither`):

```haskell
decodeStream            :: MonadThrow m => RowDecoder a -> Vector Text -> Stream m Record -> Stream m a
decodeStreamEither      :: Monad m      => RowDecoder a -> Vector Text -> Stream m Record -> Either DecodeError (Stream m (Either (Record, DecodeError) a))
decodeChunkStream       :: MonadThrow m => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Stream m (Vector a)
decodeChunkStreamEither :: Monad m      => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Either DecodeError (Stream m (Vector (Either (Record, DecodeError) a)))
```

### Batched streaming writes (`UNWIND`)

For constant-memory bulk ingestion from a stream into Neo4j, both `MonadIO` (`writeBatches` / `writeBatchesP`) and pure `Bolty :> es` (`writeBoltBatches` / `writeBoltBatchesP`) variants are provided:

```haskell
writeBatches      :: MonadIO m    => Int -> Connection -> Text -> Text -> Stream m Ps -> m Int
writeBatchesP     :: MonadIO m    => Int -> Connection -> Text -> Text -> HashMap Text Ps -> Stream m Ps -> m Int
writeBoltBatches  :: Bolty :> es  => Int               -> Text -> Text -> Stream (Eff es) Ps -> Eff es Int
writeBoltBatchesP :: Bolty :> es  => Int               -> Text -> Text -> HashMap Text Ps -> Stream (Eff es) Ps -> Eff es Int
```

Example:

```haskell
ingestEvents :: Bolt.Bolty :> es => Stream (Eff es) Bolt.Ps -> Eff es Int
ingestEvents evs = Bolt.withBoltTransaction $
  BoltS.writeBoltBatches 500
    "UNWIND $batch AS row CREATE (:Event {id: row})"
    "batch"
    evs
```

## Upgrading from 0.3.x to 0.4.0

1. **`bolty 0.5.0.0`, `packstream-bolt 0.2.0.0`, and strict `HashMap`:** `bolty-streamly 0.4.0.0` requires `bolty >= 0.5.0.0 && < 0.6` and `packstream-bolt >= 0.2.0.0 && < 0.3`, switches all parameter maps from `Data.HashMap.Lazy` to `Data.HashMap.Strict`, and drops `persist` from all Stack configurations.
2. **Removed unbracketed stream functions & `pullStream`:** The 26 unbracketed `queryStream*`, `poolStream*`, `routingStream*`, `sessionReadStream*`, and `sessionWriteStream*` functions plus low-level `pullStream` have been removed because they deferred `DISCARD` and pool release to GC on early stop (risking pool deadlocks and silent write-transaction rollbacks on `Fold.one`/`Stream.take`) or depended on internal `bolty` wire helpers. Migrate to the deterministic bracketed `withQueryStream`, `withBoltStream`, `withPoolStream`, `withRoutingStream`, `withSessionStream`, `withSessionStreamConfig`, or `withSessionStreamOutcome` paired with `decodeStream*` / `decodeChunkStream*`.
3. **Compiled `decodeStream*` & `decodeStreamEither` / `decodeChunkStreamEither` return types:** `decodeStream` and `decodeChunkStream` now fail fast with `MissingField` / `IndexOutOfBounds` even on zero-row results. `decodeStreamEither` and `decodeChunkStreamEither` now return `Either DecodeError (Stream m (Either (Record, DecodeError) a))` (and the chunked equivalent), separating schema errors from per-row failures and preserving the offending `Record`, matching `Database.Bolty.Decode.decodeRowsEither`.
4. **New `TxConfig` / `TxOutcome` session streaming & effectful batched writes:** Use `withSessionStreamConfig` for custom timeouts/metadata/impersonation/extra bookmarks, `withSessionStreamOutcome` for explicit `CommitTx`/`RollbackTx` and `TxCommitUnconfirmed` classification, and `writeBoltBatches` / `writeBoltBatchesP` inside pure `Bolty :> es` stacks without `IOE`.

## Supported GHC & Neo4j versions

- **GHC:** 9.6.7, 9.8.4, 9.10.3, 9.12.3, 9.12.4
- **Neo4j (tested via BOLT 4.4 through 5.4):** Neo4j 4.4, Neo4j 5.26 LTS, and Neo4j 2026 CalVer

## Running tests

- **Unit tests (no Neo4j required):** `stack test bolty-streamly:bolty-streamly-test --flag bolty-streamly:dev` (runs pure and loopback mock-Bolt TCP tests).
- **Live Neo4j integration tests:** `stack test bolty-streamly:bolty-streamly-integration` connects to three Neo4j instances (default host `127.0.0.1`, credentials `neo4j` / `testpassword`, configurable via `NEO4J_HOST`, `NEO4J_PORT` defaulting to `7687` for Neo4j 5.26 LTS, `NEO4J_2026_PORT` defaulting to `7690` for Neo4j 2026 CalVer, and `NEO4J_44_PORT` defaulting to `7688` for Neo4j 4.4).

## License

Apache-2.0
