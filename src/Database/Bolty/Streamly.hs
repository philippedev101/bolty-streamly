-- | Streamly streaming interface for bolty Neo4j queries.
--
-- Instead of buffering an entire result set into a @Vector@, this module
-- streams records batch-by-batch over Bolt @PULL@ as a @'Stream' m 'Record'@
-- (or @'Stream' m (V.Vector 'Record')@), allowing constant-memory consumption
-- of large result sets.
--
-- Each Bolt @PULL@ batch is drained off the wire before yielding its records,
-- which gives two key properties:
--
-- * Inside an explicit transaction (Bolt 4+), secondary queries may be run on
--   the same 'Connection' between chunks or between records (each open cursor
--   is tracked by its Bolt @qid@).
-- * When a consumer stops early (e.g. via @Stream.take@), remaining rows are
--   cleanly discarded with Bolt @DISCARD@ so the connection stays healthy and
--   reusable in the pool rather than closing the TCP socket.
--
-- === Choosing an entry point
--
-- * __Prefer the bracketed @with*Stream@ functions__ ('withQueryStream',
--   'withBoltStream', 'withPoolStream', 'withRoutingStream', 'withSessionStream')
--   for production code: they expose column headers ('rsFields'), chunk\/row
--   streams, and final 'QueryMeta', accept per-query t'StreamOptions', and
--   deterministically send @DISCARD@ (and commit\/roll back sessions) on normal
--   return, early @Stream.take@, runtime exceptions, and @ExceptT@\/@MaybeT@
--   aborts.
-- * __Use the unbracketed @poolStream*@ \/ @routingStream*@ \/ @session*Stream*@
--   functions__ when you need a first-class @Stream m a@ value consumed to EOF.
--   They are backed by @Stream.bracketIO@, so early stop or @ExceptT@\/@MaybeT@
--   aborts defer cleanup to garbage collection (and unbracketed
--   'sessionWriteStream' rolls back instead of committing on early stop).
-- * __Use bare @queryStream*@__ only when you own the 'Connection' and consume
--   every row to EOF; early stop leaves auto-commit connections in @Streaming@.
--
-- === Examples
--
-- Pooled streaming with strict decoding:
--
-- @
-- {-# LANGUAGE OverloadedStrings #-}
--
-- import           Control.Exception       (bracket)
-- import           Data.Default            (def)
-- import qualified Database.Bolty          as Bolt
-- import qualified Database.Bolty.Streamly as BoltS
-- import qualified Streamly.Data.Fold      as Fold
-- import qualified Streamly.Data.Stream    as Stream
-- import           Validation              (Validation(..))
--
-- main :: IO ()
-- main = case Bolt.validateConfig def of
--   Failure errs -> error (show errs)
--   Success cfg  ->
--     bracket (Bolt.createPool cfg Bolt.defaultPoolConfig) Bolt.destroyPool $
--       \\pool -> do
--         (names, _meta) <-
--           BoltS.withPoolStream BoltS.defaultStreamOptions pool \"MATCH (n:Person) RETURN n.name AS name\" mempty $
--             \\rs ->
--               Stream.fold Fold.toList
--                 (BoltS.decodeStream (Bolt.field \"name\" Bolt.text) (BoltS.rsFields rs) (BoltS.rsRecords rs))
--         print (length names)
-- @
--
-- Pure @effectful@ streaming without @IOE :> es@:
--
-- @
-- streamIds :: Bolt.Bolty :> es => Eff es ([Int64], Bolt.QueryMeta)
-- streamIds = Bolt.withBoltReadTransaction $
--   BoltS.withBoltStream BoltS.defaultStreamOptions \"MATCH (n) RETURN id(n) AS id\" mempty $
--     \\rs ->
--       Stream.fold Fold.toList
--         (BoltS.decodeStream (Bolt.field \"id\" Bolt.int64) (BoltS.rsFields rs) (BoltS.rsRecords rs))
-- @
module Database.Bolty.Streamly
  ( -- * Stream configuration & result handle
    StreamOptions(..)
  , defaultStreamOptions
  , ResultStream(..)
    -- * Bracketed streaming (headers, chunks/records, QueryMeta, DISCARD)
  , withQueryStream
  , withBoltStream
  , withPoolStream
  , withRoutingStream
  , withSessionStream
    -- * Composable stream decoders
  , decodeStreamEither
  , decodeStream
  , decodeChunkStreamEither
  , decodeChunkStream
    -- * Streaming queries (bare connection)
  , queryStream
  , queryStreamP
  , queryStreamAs
  , queryStreamPAs
  , queryStreamPAsEither
    -- * Low-level streaming
  , pullStream
    -- * Pool-based streaming (bracketIO)
  , poolStream
  , poolStreamP
  , poolStreamAs
  , poolStreamPAs
  , poolStreamPAsEither
  , poolChunkStreamP
    -- * Routing pool streaming (bracketIO)
  , routingStream
  , routingStreamP
  , routingStreamAs
  , routingStreamPAs
  , routingStreamPAsEither
    -- * Session streaming (bracketIO)
  , sessionReadStream
  , sessionReadStreamP
  , sessionWriteStream
  , sessionWriteStreamP
  , sessionReadStreamAs
  , sessionReadStreamPAs
  , sessionReadStreamPAsEither
  , sessionWriteStreamAs
  , sessionWriteStreamPAs
  , sessionWriteStreamPAsEither
    -- * Batched streaming writes
  , writeBatches
  , writeBatchesP
    -- * Re-exports
  , Stream
  ) where

import           Control.Exception                        (onException, throwIO)
import           Control.Monad                            (void, when)
import           Control.Monad.Catch                      (MonadCatch, MonadMask, MonadThrow)
import           Control.Monad.IO.Class                   (MonadIO, liftIO)
import qualified Data.HashMap.Lazy                        as H
import           Data.Int                                 (Int64)
import           Data.Kind                                (Type)
import qualified Data.PackStream.Ps                       as PS
import           Data.Text                                (Text)
import qualified Data.Vector                              as V
import           Effectful                                (Eff, (:>))
import           Effectful.Dispatch.Static                (unsafeEff_)
import           GHC.Stack                                (HasCallStack)
import qualified Streamly.Data.Fold                       as Fold
import           Streamly.Data.Stream                     (Stream)
import qualified Streamly.Data.Stream                     as Stream

import           Database.Bolty                           (Bolty, askConnection)
import           Database.Bolty.AccessMode                (AccessMode(..))
import           Database.Bolty.Connection                (queryPIO')
import           Database.Bolty.Connection.Type           (Connection, Error(..))
import           Database.Bolty.Decode                    (DecodeError, RowDecoder)
import           Database.Bolty.Message.Response          (QueryMeta)
import           Database.Bolty.Pool                      (BoltPool)
import           Database.Bolty.Record                    (Record)
import           Database.Bolty.Routing                   (RoutingPool)
import           Database.Bolty.Session                   (Session)
import           Database.Bolty.Streamly.Internal.Cursor
import           Database.Bolty.Streamly.Internal.Session


-- ---------------------------------------------------------------------------
-- Stream configuration
-- ---------------------------------------------------------------------------

-- | Per-query configuration for bracketed streaming queries ('withQueryStream',
-- 'withBoltStream', 'withPoolStream', 'withRoutingStream', 'withSessionStream')
-- and 'poolChunkStreamP'. Other unbracketed stream functions always use
-- @conn.fetchSize@.
type StreamOptions :: Type
data StreamOptions = StreamOptions
  { soFetchSize :: !(Maybe Int64)
  -- ^ Override the connection's default 'Database.Bolty.Connection.Type.fetchSize'
  -- for Bolt @PULL@ batches. Must be @> 0@ or @-1@ (pull all rows in one batch);
  -- passing @0@ or @< -1@ throws 'WrongMessageFormat' (and fires
  -- @queryErrorLogger@). 'Nothing' uses @conn.fetchSize@.
  }
  deriving stock (Eq, Show)

-- | Default t'StreamOptions' using the connection's configured
-- 'Database.Bolty.Connection.Type.fetchSize'.
defaultStreamOptions :: StreamOptions
defaultStreamOptions = StreamOptions { soFetchSize = Nothing }


-- ---------------------------------------------------------------------------
-- Bracketed streaming (deterministic DISCARD + QueryMeta)
-- ---------------------------------------------------------------------------

-- | Execute a streaming query on an open 'Connection' (must be in @Ready@ or
-- @TXready@ state; auto-commit @RUN@ uses 'WriteAccess'), exposing column
-- headers and single-pass chunk\/row streams to the callback and returning the
-- callback result alongside the final 'QueryMeta'.
--
-- * Fires @queryLogger@, @notificationHandler@, and @queryErrorLogger@ on
--   completion, @DISCARD@, or failure (suppressing secondary error logs during
--   exception\/abort unwind).
-- * If the callback stops consuming early (or does not consume the stream at
--   all), or exits via exception or monadic abort (@ExceptT@\/@MaybeT@),
--   remaining server-side rows are cleanly discarded with Bolt @DISCARD@ so the
--   connection stays healthy in @Ready@ or @TXready@ state.
-- * If the callback returns normally after catching a @PULL@ error, or after a
--   caught interleaved query left the connection @Failed@, or if @DISCARD@
--   itself fails, the real error (or 'InvalidState') is thrown on bracket exit.
-- * Inside an explicit transaction (Bolt 4+), secondary queries may be run on
--   @conn@ between chunks or between records.
withQueryStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Connection
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withQueryStream opts conn =
  withQueryStreamWithLift liftIO (soFetchSize opts) conn WriteAccess Nothing Nothing

-- | Like 'withQueryStream', operating directly inside any @t'Bolty' :> es@
-- effect stack (including t'Database.Bolty.BoltM') without requiring @IOE :> es@.
--
-- Deterministic @DISCARD@ cleanup runs on early stream stop, runtime
-- exceptions, and @Effectful.Error.Static.throwError@ aborts. Inside an
-- explicit transaction (e.g. 'Database.Bolty.withBoltTransaction' on Bolt 4+),
-- secondary queries may be executed inside the callback between chunks or
-- records. Combine with 'decodeStream' \/ 'decodeChunkStream' (which require
-- only @MonadThrow@) to decode rows without adding @IOE@ to your business
-- logic stack.
withBoltStream
  :: (HasCallStack, Bolty :> es)
  => StreamOptions
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream (Eff es) -> Eff es a)
  -> Eff es (a, QueryMeta)
withBoltStream opts cypher params action = do
  conn <- askConnection
  withQueryStreamWithLift unsafeEff_ (soFetchSize opts) conn WriteAccess Nothing Nothing cypher params action

-- | Like 'withQueryStream', acquiring and releasing a pooled connection for an
-- auto-commit query (no explicit transaction and no automatic retries).
-- Because early stop sends Bolt @DISCARD@ and cleanup runs via @MC.bracket@,
-- the connection is returned healthy on normal return, exceptions, and monadic
-- aborts (@ExceptT@\/@MaybeT@).
withPoolStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> BoltPool
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withPoolStream opts = withPoolStreamFetch (soFetchSize opts)

-- | Like 'withQueryStream', using a 'RoutingPool' with the given 'AccessMode'
-- for an auto-commit query. Forwards the routing pool's target database
-- ('Database.Bolty.Routing.rpRoutingDb') on auto-commit @RUN@ and invalidates
-- the cached routing table if a routing error occurs during @RUN@, @PULL@, or
-- @DISCARD@.
--
-- Note: invalidating the routing table refreshes routing for /subsequent/
-- calls; the failed streaming query itself is not automatically retried.
withRoutingStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> RoutingPool
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withRoutingStream opts = withRoutingStreamFetch (soFetchSize opts)

-- | Like 'withQueryStream', running a single streaming statement inside a
-- managed 'Session' transaction with @SessionConfig.database@ forwarding,
-- bookmark propagation, pre-@BEGIN@ stale-socket recovery and @RetryConfig@
-- backoff, and routing-table invalidation on routing errors.
--
-- Commits if the callback returns normally (even after early stream stop via
-- @DISCARD@) and rolls back cleanly via @tryRollback@ on exceptions or monadic
-- aborts (@ExceptT@\/@MaybeT@).
--
-- __Retry boundary:__ unlike non-streaming session transactions in @bolty@,
-- automatic retries only cover connection acquisition and @BEGIN@ (before any
-- query executes or rows are yielded). Failures during @RUN@, @PULL@,
-- @DISCARD@, or @COMMIT@ propagate directly to the caller (while still
-- invalidating the cached routing table on cluster routing errors).
withSessionStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Session
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStream opts = withSessionStreamFetch (soFetchSize opts)


-- ---------------------------------------------------------------------------
-- Internal ResultStream decode projections
-- ---------------------------------------------------------------------------

decodeResultStream :: MonadThrow m => RowDecoder a -> ResultStream m -> Stream m a
decodeResultStream decoder rs = decodeStream decoder (rsFields rs) (rsRecords rs)

decodeResultStreamEither :: Monad m => RowDecoder a -> ResultStream m -> Stream m (Either DecodeError a)
decodeResultStreamEither decoder rs = decodeStreamEither decoder (rsFields rs) (rsRecords rs)


-- ---------------------------------------------------------------------------
-- Bare connection streaming
-- ---------------------------------------------------------------------------

-- | Run a Cypher query on a caller-owned 'Connection' and return results as a
-- stream of records.
--
-- Bolt @RUN@ executes eagerly in 'IO' (connection must be in @Ready@ or
-- @TXready@ state), while @PULL@ batches are fetched lazily as the returned
-- stream is consumed. Column headers are not exposed (use 'withQueryStream' if
-- you need 'rsFields').
--
-- Note: because the caller retains ownership of @conn@, bare 'queryStream'
-- does not attach a GC finalizer that writes to @conn@ asynchronously.
-- Stopping early (e.g. via @Stream.take@) or aborting in @ExceptT@\/@MaybeT@
-- does __not__ send @DISCARD@, leaving an auto-commit connection stuck in
-- @Streaming@ (or leaving an open @qid@ inside an explicit transaction). Use
-- 'withQueryStream' or 'withBoltStream' whenever you may stop early and reuse
-- @conn@.
queryStream :: (HasCallStack, MonadIO m) => Connection -> Text -> IO (Stream m Record)
queryStream conn cypher = queryStreamP conn cypher H.empty

-- | Like 'queryStream', with query parameters. Same @Ready@\/@TXready@ state
-- requirements, eager @RUN@ behaviour, and early-stop caveat apply.
queryStreamP :: (HasCallStack, MonadIO m) => Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m Record)
queryStreamP conn cypher params = do
  cur <- openCursor Nothing conn cypher params
  pure $ rsRecords (cursorResultStream cur)

-- | Like 'queryStream', decoding each record using a 'RowDecoder'.
-- Throws 'DecodeError' on decode failure (synchronously discarding remaining
-- server-side rows on 'DecodeError' so the connection stays healthy). Normal
-- early stop (e.g. @Stream.take@) or @ExceptT@ aborts still do __not__ send
-- @DISCARD@; use 'withQueryStream' for deterministic cleanup on early exit.
queryStreamAs :: (HasCallStack, MonadIO m) => RowDecoder a -> Connection -> Text -> IO (Stream m a)
queryStreamAs decoder conn cypher = queryStreamPAs decoder conn cypher H.empty

-- | Like 'queryStreamAs', with query parameters.
queryStreamPAs
  :: forall m a. (HasCallStack, MonadIO m)
  => RowDecoder a -> Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m a)
queryStreamPAs decoder conn cypher params = do
  cur <- openCursor Nothing conn cypher params
  let rs :: ResultStream m
      rs = cursorResultStream cur
  pure $ Stream.mapM (\rec -> liftIO $ decodeOrThrowM decoder (rsFields rs) rec `onException` void (closeCursor cur)) (rsRecords rs)

-- | Like 'queryStreamP', decoding each record into @'Either' 'DecodeError' a@
-- so callers can handle malformed rows without aborting the stream. Does not
-- attach automatic @DISCARD@ cleanup on early stop; use 'withQueryStream' with
-- 'decodeStreamEither' if you may stop consuming early.
queryStreamPAsEither
  :: forall m a. (HasCallStack, MonadIO m)
  => RowDecoder a -> Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m (Either DecodeError a))
queryStreamPAsEither decoder conn cypher params = do
  cur <- openCursor Nothing conn cypher params
  let rs :: ResultStream m
      rs = cursorResultStream cur
  pure $ decodeResultStreamEither decoder rs


-- ---------------------------------------------------------------------------
-- Pool-based streaming (bracketIO + DISCARD)
-- ---------------------------------------------------------------------------

-- | Run a lazy auto-commit streaming query using a pooled connection. The
-- connection is checked out and @RUN@ is sent when the stream is folded (so
-- folding the same stream twice runs the query twice), and returned after
-- completion or exception.
--
-- Note: on early stop (e.g. @Stream.take@, @Fold.one@) or monadic aborts
-- (@ExceptT@\/@MaybeT@), @Stream.bracketIO@ defers @DISCARD@ and connection
-- release to garbage collection; prefer 'withPoolStream' when you need
-- immediate, deterministic cleanup.
poolStream :: (HasCallStack, MonadIO m, MonadCatch m) => BoltPool -> Text -> Stream m Record
poolStream pool cypher = poolStreamP pool cypher H.empty

-- | Like 'poolStream' but with query parameters.
poolStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m Record
poolStreamP pool cypher params =
  withPoolBracketStream Nothing pool cypher params rsRecords

-- | Like 'poolStream', decoding each record using a 'RowDecoder' and throwing
-- 'DecodeError' on the first malformed row.
poolStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> BoltPool -> Text -> Stream m a
poolStreamAs decoder pool cypher = poolStreamPAs decoder pool cypher H.empty

-- | Like 'poolStreamP', decoding each record using a 'RowDecoder' and throwing
-- 'DecodeError' on the first malformed row.
poolStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m a
poolStreamPAs decoder pool cypher params =
  withPoolBracketStream Nothing pool cypher params (decodeResultStream decoder)

-- | Like 'poolStreamPAs', yielding @'Either' 'DecodeError' a@ per record so
-- callers can handle malformed rows without aborting the stream.
poolStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
poolStreamPAsEither decoder pool cypher params =
  withPoolBracketStream Nothing pool cypher params (decodeResultStreamEither decoder)

-- | Like 'poolStreamP', yielding each Bolt @PULL@ batch as a non-empty
-- @V.Vector Record@ with configurable t'StreamOptions'. Same @Stream.bracketIO@
-- GC-deferral caveat on early stop or @ExceptT@\/@MaybeT@ aborts applies;
-- prefer 'withPoolStream' with 'rsChunks' for deterministic cleanup.
poolChunkStreamP
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => StreamOptions -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m (V.Vector Record)
poolChunkStreamP opts pool cypher params =
  withPoolBracketStream (soFetchSize opts) pool cypher params rsChunks


-- ---------------------------------------------------------------------------
-- Routing pool streaming (bracketIO + DISCARD)
-- ---------------------------------------------------------------------------

-- | Run a lazy auto-commit streaming query using a 'RoutingPool'. Selects a
-- server based on the 'AccessMode' (read replica or leader), forwards the
-- routing pool's target database ('Database.Bolty.Routing.rpRoutingDb'), and
-- invalidates the cached routing table on routing errors (for subsequent calls;
-- the failed query itself is not automatically retried).
--
-- Note: folding the same stream twice runs the query twice. On early stop
-- (e.g. @Stream.take@, @Fold.one@) or @ExceptT@\/@MaybeT@ aborts,
-- @Stream.bracketIO@ defers @DISCARD@ and connection release to garbage
-- collection; prefer 'withRoutingStream' for immediate, deterministic cleanup.
routingStream :: (HasCallStack, MonadIO m, MonadCatch m) => RoutingPool -> AccessMode -> Text -> Stream m Record
routingStream rp mode cypher = routingStreamP rp mode cypher H.empty

-- | Like 'routingStream' but with query parameters.
routingStreamP
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m Record
routingStreamP rp mode cypher params =
  withRoutingBracketStream Nothing rp mode cypher params rsRecords

-- | Like 'routingStream', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' on the first malformed row.
routingStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> RoutingPool -> AccessMode -> Text -> Stream m a
routingStreamAs decoder rp mode cypher = routingStreamPAs decoder rp mode cypher H.empty

-- | Like 'routingStreamP', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' on the first malformed row.
routingStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m a
routingStreamPAs decoder rp mode cypher params =
  withRoutingBracketStream Nothing rp mode cypher params (decodeResultStream decoder)

-- | Like 'routingStreamPAs', yielding @'Either' 'DecodeError' a@ per record so
-- callers can handle malformed rows without aborting the stream.
routingStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
routingStreamPAsEither decoder rp mode cypher params =
  withRoutingBracketStream Nothing rp mode cypher params (decodeResultStreamEither decoder)


-- ---------------------------------------------------------------------------
-- Session streaming (bracketIO with BEGIN/COMMIT + DISCARD/ROLLBACK)
-- ---------------------------------------------------------------------------

sessionStreamP
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => AccessMode -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionStreamP mode session cypher params =
  withSessionBracketStream session mode cypher params rsRecords

sessionStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => AccessMode -> RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionStreamPAs mode decoder session cypher params =
  withSessionBracketStream session mode cypher params (decodeResultStream decoder)

sessionStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => AccessMode -> RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionStreamPAsEither mode decoder session cypher params =
  withSessionBracketStream session mode cypher params (decodeResultStreamEither decoder)

-- | Run a lazy streaming read query inside a managed 'Session' transaction.
-- Handles @BEGIN@ (with pre-@BEGIN@ stale-socket recovery and @RetryConfig@
-- backoff, not covering post-@BEGIN@ failures), @COMMIT@, bookmark
-- propagation, routing-table invalidation, and connection lifecycle.
--
-- Note: folding the same stream twice runs two transactions. On early stop
-- (e.g. @Stream.take@, @Fold.one@, @Fold.head@, or an exact-size @Stream.take n@
-- that stops before polling EOF) or @ExceptT@\/@MaybeT@ aborts,
-- @Stream.bracketIO@ defers cleanup to garbage collection and rolls back the
-- transaction rather than committing; prefer 'withSessionStream' when you need
-- immediate, deterministic @DISCARD@ and commit on early exit.
sessionReadStream :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> Stream m Record
sessionReadStream session cypher = sessionReadStreamP session cypher H.empty

-- | Like 'sessionReadStream' but with query parameters.
sessionReadStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionReadStreamP = sessionStreamP ReadAccess

-- | Like 'sessionReadStream', running a streaming write query inside a managed
-- 'Session' transaction (with bookmark propagation, pre-@BEGIN@ recovery, and
-- routing-table invalidation).
--
-- Note: on early stop (including @Fold.one@ \/ @Fold.head@ on a single-row
-- @CREATE ... RETURN@ or an exact-size @Stream.take n@ that does not poll EOF)
-- or @ExceptT@\/@MaybeT@ aborts, @Stream.bracketIO@ holds server write locks
-- until garbage collection and then __rolls back__ the transaction; prefer
-- 'withSessionStream' whenever you need deterministic commit semantics.
sessionWriteStream :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> Stream m Record
sessionWriteStream session cypher = sessionWriteStreamP session cypher H.empty

-- | Like 'sessionWriteStream' but with query parameters.
sessionWriteStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionWriteStreamP = sessionStreamP WriteAccess

-- | Like 'sessionReadStream', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' (rolling back the transaction) on the first bad row.
sessionReadStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> Session -> Text -> Stream m a
sessionReadStreamAs decoder session cypher =
  sessionReadStreamPAs decoder session cypher H.empty

-- | Like 'sessionReadStreamP', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' (rolling back the transaction) on the first bad row.
sessionReadStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionReadStreamPAs = sessionStreamPAs ReadAccess

-- | Like 'sessionReadStreamPAs', yielding @'Either' 'DecodeError' a@ per record
-- so malformed rows do not abort or roll back the transaction.
sessionReadStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionReadStreamPAsEither = sessionStreamPAsEither ReadAccess

-- | Like 'sessionWriteStream', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' (__rolling back the entire write transaction__) on the
-- first bad row.
sessionWriteStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> Session -> Text -> Stream m a
sessionWriteStreamAs decoder session cypher =
  sessionWriteStreamPAs decoder session cypher H.empty

-- | Like 'sessionWriteStreamP', decoding each record using a 'RowDecoder' and
-- throwing 'DecodeError' (__rolling back the entire write transaction__) on the
-- first bad row.
sessionWriteStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionWriteStreamPAs = sessionStreamPAs WriteAccess

-- | Like 'sessionWriteStreamPAs', yielding @'Either' 'DecodeError' a@ per
-- record so malformed rows do not abort or roll back the write transaction
-- (commits when consumed to EOF).
sessionWriteStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionWriteStreamPAsEither = sessionStreamPAsEither WriteAccess


-- ---------------------------------------------------------------------------
-- Batched streaming writes (UNWIND sink)
-- ---------------------------------------------------------------------------

-- | Consume a stream of PackStream values in fixed-size batches, executing
-- @cypher@ once per batch with the batch list bound to @paramName@.
--
-- * Connection must be in @Ready@ or @TXready@ state; an empty stream executes
--   zero queries and returns @0@.
-- * Throws 'WrongMessageFormat' if @batchSize <= 0@.
-- * __Atomicity:__ each batch executes a separate 'queryPIO'' call. On a
--   @Ready@ (auto-commit) connection, earlier batches stay committed if a later
--   batch fails; wrap in 'Database.Bolty.withTransaction' or
--   'Database.Bolty.withBoltTransaction' if you need all-or-nothing atomicity.
-- * Returned records from each batch query are buffered and discarded by
--   'queryPIO'', so keep @cypher@ side-effect-only (no large @RETURN@ clause)
--   to maintain @O(batchSize)@ memory usage.
--
-- @
-- written <-
--   Bolt.withTransaction conn $
--     \\c -> BoltS.writeBatches 500 c \"UNWIND $batch AS row CREATE (:Event {id: row})\" \"batch\" eventStream
-- @
writeBatches
  :: (HasCallStack, MonadIO m)
  => Int
  -> Connection
  -> Text
  -> Text
  -> Stream m PS.Ps
  -> m Int
writeBatches batchSize conn cypher paramName =
  writeBatchesP batchSize conn cypher paramName H.empty

-- | Like 'writeBatches', merging additional static parameters into each batch
-- execution (the batch parameter @paramName@ overrides any key of the same name).
-- Same atomicity, state, and @O(batchSize)@ memory caveats as 'writeBatches' apply.
writeBatchesP
  :: forall m. (HasCallStack, MonadIO m)
  => Int
  -> Connection
  -> Text
  -> Text
  -> H.HashMap Text PS.Ps
  -> Stream m PS.Ps
  -> m Int
writeBatchesP batchSize conn cypher paramName extraParams stream = do
  when (batchSize <= 0) $
    liftIO $ throwIO $ WrongMessageFormat "writeBatches batchSize must be > 0"
  Stream.fold Fold.sum
    . Stream.mapM flushBatch
    $ Stream.groupsOf batchSize (Fold.tee Fold.length Fold.toList) stream
  where
    flushBatch :: (Int, [PS.Ps]) -> m Int
    flushBatch (len, items) = do
      let batchPs = PS.PsList (V.fromListN len items)
          params  = H.insert paramName batchPs extraParams
      liftIO $ void $ queryPIO' conn cypher params
      pure len
