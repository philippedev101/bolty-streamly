# bolty-streamly

Streaming interface for the [bolty](https://github.com/philippedev101/bolty) Neo4j driver, built on [streamly](https://hackage.haskell.org/package/streamly-core).

## Why streaming?

bolty's standard `query` functions buffer the entire result set into a `Vector` before returning. For large result sets (millions of rows, graph traversals, data exports), this can use a lot of memory.

bolty-streamly pulls records in bounded batches via the Bolt protocol's `PULL` mechanism and exposes them as a `MonadIO m => Stream m` (row-by-row or chunk-by-chunk), giving you constant-memory consumption regardless of result set size.

Each Bolt `PULL` batch is drained off the wire before yielding its records, which gives three important properties:

- **Bolt 4+ `qid` interleaving:** inside an explicit transaction, secondary queries can be run on the same `Connection` (or `BoltM` action) between chunks or between rows while the outer stream stays open.
- **Clean early termination (`DISCARD`):** stopping a stream early (e.g. `Stream.take`) sends Bolt `DISCARD {n = -1}` instead of closing the TCP socket, so pooled connections remain healthy and reusable.
- **Full observability:** streaming queries fire `Config.queryLogger` and `Config.notificationHandler` on completion (including after `DISCARD`).

## Quick start

```haskell
import qualified Database.Bolty          as Bolt
import qualified Database.Bolty.Streamly as BoltS
import qualified Streamly.Data.Stream    as Stream
import qualified Streamly.Data.Fold      as Fold
import           Data.Default            (def)
import           Validation              (Validation(..))

main :: IO ()
main = do
  let cfg = def{ Bolt.scheme = Bolt.Basic "neo4j" "password", Bolt.use_tls = False }
  case Bolt.validateConfig cfg of
    Failure _ -> error "bad config"
    Success vc -> do
      pool <- Bolt.createPool vc Bolt.defaultPoolConfig
      let s = BoltS.poolStream pool "MATCH (n:Person) RETURN n.name AS name"
      count <- Stream.fold Fold.length s
      putStrLn $ "Processed " <> show count <> " records"
      Bolt.destroyPool pool
```

## API overview

All stream-returning functions are polymorphic over `MonadIO m => Stream m ...` (plus `MonadCatch m` for `Stream.bracketIO`-backed pool, routing, and session streams), so they work directly in `IO`, `BoltM`, `ReaderT`/`RIO`, or `effectful` stacks without manual hoisting.

### Bracketed streaming (headers, chunks, `QueryMeta`, `DISCARD`)

When you need column names (`rsFields`), batch-level chunks (`rsChunks`), final `QueryMeta` / `QueryStats`, per-query `soFetchSize`, or deterministic `DISCARD` cleanup even if the stream is not consumed:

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
withBoltStream    ::                             StreamOptions                -> Text -> HashMap Text Ps -> (ResultStream BoltM -> BoltM a) -> BoltM (a, QueryMeta)
withPoolStream    :: (MonadIO m, MonadMask m) => StreamOptions -> BoltPool    -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withRoutingStream :: (MonadIO m, MonadMask m) => StreamOptions -> RoutingPool -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
withSessionStream :: (MonadIO m, MonadMask m) => StreamOptions -> Session     -> AccessMode -> Text -> HashMap Text Ps -> (ResultStream m -> m a) -> m (a, QueryMeta)
```

Example: streaming chunks in `BoltM` inside an explicit read transaction while running secondary enrichment queries on the same connection:

```haskell
Bolt.withReadTransaction' pool $ \conn -> Bolt.runBolt conn $ do
  (results, meta) <- BoltS.withBoltStream
    BoltS.defaultStreamOptions{ BoltS.soFetchSize = Just 100 }
    "MATCH (p:Person) RETURN p.id AS id"
    mempty
    $ \rs -> do
        let decodedChunks = BoltS.decodeChunkStreamEither (Bolt.field "id" Bolt.int64) (BoltS.rsFields rs) (BoltS.rsChunks rs)
        Stream.fold (Fold.foldlM' enrichBatch (pure [])) decodedChunks
  pure (results, meta)
```

### Composable & tolerant decoding (`Either DecodeError`)

Instead of aborting the whole stream on the first malformed row, use the `Either DecodeError` combinators or `*PAsEither` variants:

```haskell
decodeStreamEither      :: Monad m   => RowDecoder a -> Vector Text -> Stream m Record -> Stream m (Either DecodeError a)
decodeStream            :: MonadIO m => RowDecoder a -> Vector Text -> Stream m Record -> Stream m a
decodeChunkStreamEither :: Monad m   => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Stream m (Vector (Either DecodeError a))
decodeChunkStream       :: MonadIO m => RowDecoder a -> Vector Text -> Stream m (Vector Record) -> Stream m (Vector a)
```

### Pure stream entry points (`bracketIO`)

Streams from pool, routing, and session functions are ordinary values that acquire resources when consumption begins and release them (with `DISCARD` if stopped early) when consumption ends or errors:

- **Direct connection:** `queryStream`, `queryStreamP`, `queryStreamAs`, `queryStreamPAs`, `queryStreamPAsEither` (caller-owned `Connection`; use `withQueryStream` or `withBoltStream` when stopping early to guarantee `DISCARD` before reusing the connection)
- **Connection pool:** `poolStream`, `poolStreamP`, `poolStreamAs`, `poolStreamPAs`, `poolStreamPAsEither`, `poolChunkStreamP`
- **Routing pool:** `routingStream`, `routingStreamP`, `routingStreamAs`, `routingStreamPAs`, `routingStreamPAsEither`
- **Session (causal consistency):** `sessionReadStream`, `sessionReadStreamP`, `sessionReadStreamAs`, `sessionReadStreamPAs`, `sessionReadStreamPAsEither`, `sessionWriteStream`, `sessionWriteStreamP`, `sessionWriteStreamAs`, `sessionWriteStreamPAs`, `sessionWriteStreamPAsEither`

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

If you manually sent a low-level `requestResponseRunIO` and want to stream the `PULL` phase directly:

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

## Supported GHC versions

9.6.7, 9.8.4, 9.10.3, 9.12.3, 9.12.4

## License

Apache-2.0
