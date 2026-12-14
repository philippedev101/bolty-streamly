-- | Streamly streaming interface for the @bolty@ Neo4j driver.
--
-- Instead of buffering an entire result set into a @Vector@, this module
-- streams records batch-by-batch over Bolt @PULL@ as a
-- @'Stream' m t'Database.Bolty.Record'@ (or
-- @'Stream' m (V.Vector t'Database.Bolty.Record')@), allowing constant-memory
-- consumption of large result sets.
--
-- Every streaming entry point is bracketed around the underlying Bolt cursor
-- (and pooled connection \/ session transaction), giving three guarantees:
--
-- * __Deterministic cleanup:__ stopping early (e.g. via @Stream.take@ or
--   @Fold.one@), runtime exceptions, and monadic aborts (@ExceptT@\/@MaybeT@,
--   @Effectful.Error.Static@) deterministically send Bolt @DISCARD {n = -1}@
--   and return pooled connections immediately rather than deferring cleanup to
--   garbage collection.
-- * __Bolt 4+ @qid@ interleaving:__ each Bolt @PULL@ batch is drained off the
--   wire before yielding records, so inside an explicit transaction secondary
--   queries may run on the same t'Connection' (or @t'Bolty' :> es@ stack)
--   between chunks or between records.
-- * __Compiled O(1) decoding & full observability:__ 'decodeStream',
--   'decodeStreamEither', 'decodeChunkStream', and 'decodeChunkStreamEither'
--   compile t'Database.Bolty.RowDecoder' column indices once per query (failing
--   fast on missing columns even on zero-row results), and all streaming
--   queries fire @queryLogger@, @queryErrorLogger@, and @notificationHandler@.
--
-- === Examples
--
-- Pooled streaming with strict compiled decoding:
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
-- Pure @effectful@ streaming and batched writes without @IOE :> es@:
--
-- @
-- streamIds :: Bolt.Bolty :> es => Eff es ([Int64], Bolt.QueryMeta)
-- streamIds = Bolt.withBoltReadTransaction $
--   BoltS.withBoltStream BoltS.defaultStreamOptions \"MATCH (n) RETURN id(n) AS id\" mempty $
--     \\rs ->
--       Stream.fold Fold.toList
--         (BoltS.decodeStream (Bolt.field \"id\" Bolt.int64) (BoltS.rsFields rs) (BoltS.rsRecords rs))
--
-- ingestEvents :: Bolt.Bolty :> es => Stream (Eff es) Ps -> Eff es Int
-- ingestEvents evs = Bolt.withBoltTransaction $
--   BoltS.writeBoltBatches 500 \"UNWIND $batch AS row CREATE (:Event {id: row})\" \"batch\" evs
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
  , withSessionStreamConfig
  , withSessionStreamOutcome
    -- * Composable compiled stream decoders
  , decodeStream
  , decodeStreamEither
  , decodeChunkStream
  , decodeChunkStreamEither
    -- * Batched streaming writes (UNWIND)
  , writeBatches
  , writeBatchesP
  , writeBoltBatches
  , writeBoltBatchesP
    -- * Re-exports
  , Stream
  ) where

import           Control.Exception                        (throwIO, toException)
import           Control.Monad                            (void, when)
import           Control.Monad.Catch                      (MonadMask)
import           Control.Monad.IO.Class                   (MonadIO, liftIO)
import qualified Data.HashMap.Strict                      as HM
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

import           Database.Bolty                           (Bolty, Connection, askConnection)
import           Database.Bolty.AccessMode                (AccessMode(..))
import qualified Database.Bolty.Internal                  as BI
import           Database.Bolty.Pool                      (BoltPool)
import           Database.Bolty.Routing                   (RoutingPool)
import           Database.Bolty.Session                   (Session)
import           Database.Bolty.Streamly.Internal.Cursor
import           Database.Bolty.Streamly.Internal.Session
import           Database.Bolty.Types                     (Error(..), QueryMeta, TxConfig(..),
                                                           TxDecision, TxOutcome, defaultTxConfig)


-- ---------------------------------------------------------------------------
-- Stream configuration
-- ---------------------------------------------------------------------------

-- | Per-query configuration for bracketed streaming queries ('withQueryStream',
-- 'withBoltStream', 'withPoolStream', 'withRoutingStream', 'withSessionStream',
-- 'withSessionStreamConfig', 'withSessionStreamOutcome').
type StreamOptions :: Type
data StreamOptions = StreamOptions
  { soFetchSize :: !(Maybe Int64)
  -- ^ Override the connection's default @fetchSize@ for Bolt @PULL@ batches.
  -- Must be @> 0@ or @-1@ (pull all rows in one batch); passing @0@ or @< -1@
  -- throws 'WrongMessageFormat' (immediately before checkout on pool, routing,
  -- and session streams; and firing @queryErrorLogger@ on 'withQueryStream'
  -- and 'withBoltStream'). 'Nothing' uses the connection's configured
  -- @fetchSize@.
  }
  deriving stock (Eq, Show)

-- | Default t'StreamOptions' using the connection's configured @fetchSize@.
defaultStreamOptions :: StreamOptions
defaultStreamOptions = StreamOptions { soFetchSize = Nothing }


-- ---------------------------------------------------------------------------
-- Bracketed streaming (deterministic DISCARD + QueryMeta)
-- ---------------------------------------------------------------------------

-- | Execute a streaming query on an open t'Connection' (must be in @Ready@ or
-- @TXready@ state; auto-commit @RUN@ uses 'WriteAccess'), exposing column
-- headers and single-pass chunk\/row streams to the callback and returning the
-- callback result alongside the final t'QueryMeta'.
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
  -> HM.HashMap Text PS.Ps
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
-- only @MonadThrow@) or 'decodeStreamEither' \/ 'decodeChunkStreamEither' to
-- decode rows without adding @IOE@ to your business logic stack.
withBoltStream
  :: (HasCallStack, Bolty :> es)
  => StreamOptions
  -> Text
  -> HM.HashMap Text PS.Ps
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
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withPoolStream opts = withPoolStreamFetch (soFetchSize opts)

-- | Like 'withQueryStream', using a t'RoutingPool' with the given 'AccessMode'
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
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withRoutingStream opts = withRoutingStreamFetch (soFetchSize opts)

-- | Like 'withQueryStream', running a single streaming statement inside a
-- managed t'Session' transaction with the given 'AccessMode',
-- @SessionConfig.database@ forwarding, bookmark propagation, pre-@BEGIN@
-- stale-socket recovery and @RetryConfig@ backoff, and routing-table
-- invalidation on routing errors.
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
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStream opts sess mode =
  withSessionStreamConfig opts sess defaultTxConfig { txMode = mode }

-- | Like 'withSessionStream', accepting a full t'TxConfig' (access mode,
-- transaction timeout, transaction metadata, extra bookmarks, database, and
-- impersonated user), matching 'Database.Bolty.withSessionTxConfig'.
--
-- Inherits the session's database when @txDatabase@ is 'Nothing' (rejecting
-- mismatched explicit databases with 'WrongMessageFormat'), merges session
-- bookmarks with @txBookmarks@, updates the session bookmark on commit, and
-- sends @ManagedTransactions@ telemetry once.
withSessionStreamConfig
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Session
  -> TxConfig
  -> Text
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStreamConfig opts = withSessionStreamConfigFetch (soFetchSize opts)

-- | Single-attempt (non-retrying) explicit-decision streaming transaction on a
-- t'Session' with full t'TxConfig' options, matching
-- 'Database.Bolty.withSessionTxOutcome'.
--
-- Lets the callback inspect streamed rows and return 'Database.Bolty.CommitTx'
-- or 'Database.Bolty.RollbackTx':
--
-- * On 'Database.Bolty.RollbackTx', rolls back cleanly and returns
--   @'Database.Bolty.TxRolledBack' (val, meta)@ without updating session
--   bookmarks or sending telemetry.
-- * On 'Database.Bolty.CommitTx', explicit server rejections
--   ('ResponseErrorFailure', 'ResponseErrorIgnored') and pre-send state errors
--   ('InvalidState') propagate as exceptions (preserving healthy @Ready@
--   connections), while genuinely ambiguous wire\/timeout @COMMIT@ failures
--   mark the connection @Defunct@ and return
--   @'Database.Bolty.TxCommitUnconfirmed' (val, meta) err@.
-- * On a routed session, refreshes the routing table and retries once if all
--   cached servers fail, a per-address pool is evicted, or a demoted server
--   rejects @BEGIN@ with a routing error (never re-running the callback).
withSessionStreamOutcome
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Session
  -> TxConfig
  -> Text
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m (a, TxDecision))
  -> m (TxOutcome (a, QueryMeta))
withSessionStreamOutcome opts = withSessionStreamOutcomeFetch (soFetchSize opts)


-- ---------------------------------------------------------------------------
-- Batched streaming writes (UNWIND sink)
-- ---------------------------------------------------------------------------

writeBatchesWithLift
  :: forall m. (HasCallStack, Monad m)
  => (forall x. IO x -> m x)
  -> Int
  -> Connection
  -> Text
  -> Text
  -> HM.HashMap Text PS.Ps
  -> Stream m PS.Ps
  -> m Int
writeBatchesWithLift liftToM batchSize conn cypher paramName extraParams stream = do
  when (batchSize <= 0) $
    liftToM $ do
      let err = WrongMessageFormat "writeBatches batchSize must be > 0"
      BI.fireErrorLogger conn cypher extraParams (toException err) 0
      throwIO err
  Stream.fold Fold.sum
    . Stream.mapM flushBatch
    $ Stream.groupsOf batchSize (Fold.tee Fold.length Fold.toList) stream
  where
    flushBatch :: (Int, [PS.Ps]) -> m Int
    flushBatch (len, items) = do
      let batchPs = PS.PsList (V.fromListN len items)
          params  = HM.insert paramName batchPs extraParams
      liftToM $ void $ BI.queryPIO' conn cypher params
      pure len

-- | Consume a stream of PackStream values in fixed-size batches, executing
-- @cypher@ once per batch with the batch list bound to @paramName@.
--
-- * Connection must be in @Ready@ or @TXready@ state; an empty stream executes
--   zero queries and returns @0@.
-- * Throws 'WrongMessageFormat' (and fires @queryErrorLogger@) if
--   @batchSize <= 0@.
-- * __Atomicity:__ each batch executes a separate query call. On a @Ready@
--   (auto-commit) connection, earlier batches stay committed if a later batch
--   fails; wrap in 'Database.Bolty.withTransaction' or
--   'Database.Bolty.withBoltTransaction' if you need all-or-nothing atomicity.
-- * Returned records from each batch query are buffered and discarded, so keep
--   @cypher@ side-effect-only (no large @RETURN@ clause) to maintain
--   @O(batchSize)@ memory usage.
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
  writeBatchesP batchSize conn cypher paramName HM.empty

-- | Like 'writeBatches', merging additional static parameters into each batch
-- execution (the batch parameter @paramName@ overrides any key of the same name).
-- Same atomicity, state, and @O(batchSize)@ memory caveats as 'writeBatches' apply.
writeBatchesP
  :: (HasCallStack, MonadIO m)
  => Int
  -> Connection
  -> Text
  -> Text
  -> HM.HashMap Text PS.Ps
  -> Stream m PS.Ps
  -> m Int
writeBatchesP = writeBatchesWithLift liftIO

-- | Like 'writeBatches', operating directly inside any @t'Bolty' :> es@ effect
-- stack (including t'Database.Bolty.BoltM') without requiring @IOE :> es@.
--
-- @
-- ingestEvents :: Bolt.Bolty :> es => Stream (Eff es) Ps -> Eff es Int
-- ingestEvents evs = Bolt.withBoltTransaction $
--   BoltS.writeBoltBatches 500 \"UNWIND $batch AS row CREATE (:Event {id: row})\" \"batch\" evs
-- @
writeBoltBatches
  :: (HasCallStack, Bolty :> es)
  => Int
  -> Text
  -> Text
  -> Stream (Eff es) PS.Ps
  -> Eff es Int
writeBoltBatches batchSize cypher paramName =
  writeBoltBatchesP batchSize cypher paramName HM.empty

-- | Like 'writeBoltBatches', merging additional static parameters into each
-- batch execution (the batch parameter @paramName@ overrides any key of the
-- same name).
writeBoltBatchesP
  :: (HasCallStack, Bolty :> es)
  => Int
  -> Text
  -> Text
  -> HM.HashMap Text PS.Ps
  -> Stream (Eff es) PS.Ps
  -> Eff es Int
writeBoltBatchesP batchSize cypher paramName extraParams stream = do
  conn <- askConnection
  writeBatchesWithLift unsafeEff_ batchSize conn cypher paramName extraParams stream
