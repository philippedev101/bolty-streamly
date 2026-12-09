-- | Streamly streaming interface for bolty Neo4j queries.
--
-- Instead of buffering an entire result set into a 'V.Vector', this module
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
-- @
-- import qualified Database.Bolty           as Bolt
-- import qualified Database.Bolty.Streamly  as BoltS
-- import qualified Streamly.Data.Stream     as Stream
-- import qualified Streamly.Data.Fold       as Fold
--
-- main :: IO ()
-- main = do
--   pool <- Bolt.createPool cfg Bolt.defaultPoolConfig
--   let s = BoltS.poolStream pool \"MATCH (n) RETURN n\"
--   count <- Stream.fold Fold.length s
--   Bolt.destroyPool pool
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
    -- * Pool-based streaming
  , poolStream
  , poolStreamP
  , poolStreamAs
  , poolStreamPAs
  , poolStreamPAsEither
  , poolChunkStreamP
    -- * Routing pool streaming
  , routingStream
  , routingStreamP
  , routingStreamAs
  , routingStreamPAs
  , routingStreamPAsEither
    -- * Session streaming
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

import           Control.Exception              (SomeAsyncException, SomeException, finally,
                                                  fromException, mask_, onException, throwIO, try)
import           Control.Monad                  (unless, void)
import           Control.Monad.Catch            (MonadCatch, MonadMask)
import qualified Control.Monad.Catch            as MC
import           Control.Monad.IO.Class         (MonadIO, liftIO)
import           Data.Int                       (Int64)
import           Data.IORef                     (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.Kind                      (Type)
import           Data.Maybe                     (fromMaybe)
import           Data.Text                      (Text)
import           Data.Word                      (Word64)
import           GHC.Clock                      (getMonotonicTimeNSec)
import           GHC.Stack                      (HasCallStack)
import qualified Data.HashMap.Lazy              as H
import qualified Data.PackStream.Ps             as PS
import           Data.PackStream.Result         (Result(..))
import qualified Data.Vector                    as V
import           Streamly.Data.Stream           (Stream)
import qualified Streamly.Data.Stream           as Stream
import qualified Streamly.Data.Fold             as Fold

import           Database.Bolty                 (BoltM, askConnection)
import           Database.Bolty.AccessMode      (AccessMode(..))
import           Database.Bolty.Connection      (fireStreamLogger, queryPIO', requestDiscardIO,
                                                  requestPullBatchIO, requestRunStreamWithModeIO)
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Type
import           Database.Bolty.Decode          (DecodeError, RowDecoder, decodeRow)
import           Database.Bolty.Message.Request (Begin(Begin), Pull(..), Request(..), TelemetryApi(..))
import           Database.Bolty.Message.Response (Failure(..), QueryMeta, Response(..), SuccessRun,
                                                   successFields, successQid)
import           Database.Bolty.Pool            (BoltPool, CheckedOutConnection, cocConnection,
                                                  acquireConnection, releaseConnection,
                                                  releaseConnectionOnError)
import           Database.Bolty.Record          (Record)
import           Database.Bolty.Routing         (RoutingPool, acquireRoutingConnection)
import           Database.Bolty.Session         (BookmarkManager, Session(..), SessionConfig(..),
                                                  SessionPool(..), getBookmarks, updateBookmark)


-- ---------------------------------------------------------------------------
-- Options & result handle
-- ---------------------------------------------------------------------------

-- | Per-query configuration for streaming queries.
type StreamOptions :: Type
data StreamOptions = StreamOptions
  { soFetchSize :: !(Maybe Int64)
  -- ^ Override the connection's default 'fetchSize' for Bolt @PULL@ batches.
  -- Must be @> 0@ or @-1@ (pull all rows in one batch). 'Nothing' uses
  -- @conn.fetchSize@.
  }
  deriving stock (Eq, Show)

-- | Default 'StreamOptions' using the connection's configured 'fetchSize'.
defaultStreamOptions :: StreamOptions
defaultStreamOptions = StreamOptions { soFetchSize = Nothing }


-- | Handle to an open streaming query, exposing column headers and both
-- batch-level and row-level streams.
--
-- Both 'rsChunks' and 'rsRecords' draw from the same underlying Bolt cursor,
-- so consume one or the other (not both) within a single bracket invocation.
type ResultStream :: (Type -> Type) -> Type
type role ResultStream nominal
data ResultStream m = ResultStream
  { rsFields  :: !(V.Vector Text)
  -- ^ Column names returned by Bolt @RUN@.
  , rsChunks  :: !(Stream m (V.Vector Record))
  -- ^ Stream of non-empty record batches (up to @fetchSize@ records per Bolt @PULL@).
  , rsRecords :: !(Stream m Record)
  -- ^ Stream of individual records flattened from 'rsChunks'.
  }


-- ---------------------------------------------------------------------------
-- Composable stream decoders
-- ---------------------------------------------------------------------------

-- | Decode each record in a stream using a 'RowDecoder' and column headers,
-- yielding @'Either' 'DecodeError' a@ so callers can handle malformed rows
-- without aborting the stream.
decodeStreamEither :: Monad m => RowDecoder a -> V.Vector Text -> Stream m Record -> Stream m (Either DecodeError a)
decodeStreamEither decoder cols = fmap (decodeRow decoder cols)

-- | Decode each record in a stream using a 'RowDecoder' and column headers,
-- throwing 'DecodeError' on the first malformed row.
decodeStream :: MonadIO m => RowDecoder a -> V.Vector Text -> Stream m Record -> Stream m a
decodeStream decoder cols = Stream.mapM (liftIO . decodeOrThrow decoder cols)

-- | Decode each chunk of records into @V.Vector ('Either' 'DecodeError' a)@.
decodeChunkStreamEither
  :: Monad m
  => RowDecoder a -> V.Vector Text -> Stream m (V.Vector Record) -> Stream m (V.Vector (Either DecodeError a))
decodeChunkStreamEither decoder cols = fmap (V.map (decodeRow decoder cols))

-- | Decode each chunk of records, throwing 'DecodeError' on the first malformed row.
decodeChunkStream
  :: MonadIO m
  => RowDecoder a -> V.Vector Text -> Stream m (V.Vector Record) -> Stream m (V.Vector a)
decodeChunkStream decoder cols = Stream.mapM (liftIO . V.mapM (decodeOrThrow decoder cols))

-- | Decode a single record, throwing 'Database.Bolty.Decode.DecodeError' on failure.
decodeOrThrow :: RowDecoder a -> V.Vector Text -> Record -> IO a
decodeOrThrow decoder columns record =
  case decodeRow decoder columns record of
    Right a  -> pure a
    Left err -> throwIO err


-- ---------------------------------------------------------------------------
-- Internal cursor engine (batch-drained PULL, qid, DISCARD, queryLogger)
-- ---------------------------------------------------------------------------

type CursorState :: Type
data CursorState = CursorState
  { csHasMore :: !Bool
  , csPulled  :: !Int
  , csMeta    :: !(Maybe QueryMeta)
  , csClosed  :: !Bool
  }

type Cursor :: Type
data Cursor = Cursor
  { curConn       :: !Connection
  , curCypher     :: !Text
  , curParams     :: !(H.HashMap Text PS.Ps)
  , curRunResp    :: !SuccessRun
  , curIsExplicit :: !Bool
  , curFetchSize  :: !Int64
  , curStartNs    :: !Word64
  , curStateRef   :: !(IORef CursorState)
  }

openCursor :: HasCallStack => StreamOptions -> Connection -> Text -> H.HashMap Text PS.Ps -> IO Cursor
openCursor opts conn = openCursorWithMode opts conn WriteAccess

openCursorWithMode
  :: HasCallStack
  => StreamOptions -> Connection -> AccessMode -> Text -> H.HashMap Text PS.Ps -> IO Cursor
openCursorWithMode opts conn accessMode cypher params = do
  let fetchSz = fromMaybe conn.fetchSize (soFetchSize opts)
  whenInvalidFetchSize fetchSz
  t0 <- getMonotonicTimeNSec
  (runResp, isExplicit) <- requestRunStreamWithModeIO conn accessMode cypher params
  ref <- newIORef CursorState
    { csHasMore = True
    , csPulled  = 0
    , csMeta    = Nothing
    , csClosed  = False
    }
  pure Cursor
    { curConn       = conn
    , curCypher     = cypher
    , curParams     = params
    , curRunResp    = runResp
    , curIsExplicit = isExplicit
    , curFetchSize  = fetchSz
    , curStartNs    = t0
    , curStateRef   = ref
    }
  where
    whenInvalidFetchSize :: Int64 -> IO ()
    whenInvalidFetchSize n
      | n == 0 || n < -1 = throwIO $ WrongMessageFormat "StreamOptions soFetchSize must be > 0 or -1"
      | otherwise        = pure ()

-- | Pull the next non-empty batch from the cursor, or 'Nothing' when exhausted.
pullNextChunk :: HasCallStack => Cursor -> IO (Maybe (V.Vector Record))
pullNextChunk cur@Cursor{curConn, curCypher, curParams, curRunResp, curIsExplicit, curFetchSize, curStartNs, curStateRef} = do
  st <- readIORef curStateRef
  if csClosed st || not (csHasMore st)
    then pure Nothing
    else do
      (recs, hasMore, mMeta) <-
        requestPullBatchIO curConn curFetchSize (successQid curRunResp) curIsExplicit
          `onException` writeIORef curStateRef st { csHasMore = False, csClosed = True }
      let pulled' = csPulled st + V.length recs
      if hasMore
        then do
          writeIORef curStateRef st { csHasMore = True, csPulled = pulled' }
          if V.null recs
            then pullNextChunk cur
            else pure (Just recs)
        else do
          t1 <- getMonotonicTimeNSec
          writeIORef curStateRef CursorState
            { csHasMore = False
            , csPulled  = pulled'
            , csMeta    = mMeta
            , csClosed  = True
            }
          case mMeta of
            Just meta -> fireStreamLogger curConn curCypher curParams curRunResp pulled' meta (t1 - curStartNs)
            Nothing   -> pure ()
          if V.null recs
            then pure Nothing
            else pure (Just recs)

-- | Catch synchronous exceptions only, always rethrowing async exceptions
-- (such as @ThreadKilled@ or @UserInterrupt@).
trySync :: IO a -> IO (Either SomeException a)
trySync action = do
  res <- try @SomeException action
  case res of
    Left e | Just (_ :: SomeAsyncException) <- fromException e -> throwIO e
    other -> pure other

-- | Close the cursor cleanly. If rows remain on the server and the connection
-- is at a clean wire boundary (@TXready@ for explicit transactions, @Streaming@
-- for auto-commit queries), sends Bolt @DISCARD {n = -1, qid}@ so the
-- connection returns cleanly to @Ready@ or @TXready@ for reuse.
-- If an explicit transaction cursor was interrupted mid-response (@TXstreaming@),
-- marks the connection 'Defunct' instead of writing onto a dirty wire.
closeCursor :: Cursor -> IO (Maybe QueryMeta)
closeCursor Cursor{curConn, curCypher, curParams, curRunResp, curIsExplicit, curStartNs, curStateRef} = mask_ $ do
  st <- readIORef curStateRef
  if csClosed st
    then pure (csMeta st)
    else do
      connSt <- P.getState curConn
      let canDiscard = if curIsExplicit
            then connSt == TXready
            else connSt == Streaming
      if canDiscard
        then do
          res <- trySync $ requestDiscardIO curConn (successQid curRunResp) curIsExplicit
          case res of
            Right meta -> do
              t1 <- getMonotonicTimeNSec
              writeIORef curStateRef st
                { csHasMore = False
                , csMeta    = Just meta
                , csClosed  = True
                }
              void $ trySync $
                fireStreamLogger curConn curCypher curParams curRunResp (csPulled st) meta (t1 - curStartNs)
              pure (Just meta)
            Left _ -> do
              writeIORef curStateRef st { csHasMore = False, csClosed = True }
              stAfter <- P.getState curConn
              unless curIsExplicit $
                if stAfter == Streaming then P.setState curConn Defunct else pure ()
              pure Nothing
        else do
          writeIORef curStateRef st { csHasMore = False, csClosed = True }
          if curIsExplicit && connSt == TXstreaming
            then P.setState curConn Defunct
            else pure ()
          pure (csMeta st)

cursorResultStream :: MonadIO m => Cursor -> ResultStream m
cursorResultStream cur =
  let chunks = Stream.unfoldrM (\c -> liftIO (fmap (, c) <$> pullNextChunk c)) cur
      recs   = Stream.concatMap (Stream.fromList . V.toList) chunks
  in ResultStream
       { rsFields  = successFields (curRunResp cur)
       , rsChunks  = chunks
       , rsRecords = recs
       }


-- ---------------------------------------------------------------------------
-- Bracketed streaming (deterministic DISCARD + QueryMeta)
-- ---------------------------------------------------------------------------

-- | Execute a streaming query on an open 'Connection', exposing column headers
-- and chunk/row streams to the callback and returning the callback result
-- alongside the final 'QueryMeta'.
--
-- If the callback stops consuming early (or does not consume the stream at
-- all), remaining server-side rows are cleanly discarded with Bolt @DISCARD@
-- so the connection stays healthy in @Ready@ or @TXready@ state.
--
-- Inside an explicit transaction (Bolt 4+), secondary queries may be run on
-- @conn@ between chunks or between records.
withQueryStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Connection
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withQueryStream opts conn = withQueryStreamWithMode opts conn WriteAccess

withQueryStreamWithMode
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Connection
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withQueryStreamWithMode opts conn accessMode cypher params action = MC.mask $ \restore -> do
  cur <- liftIO $ openCursorWithMode opts conn accessMode cypher params
  a <- restore (action (cursorResultStream cur))
         `MC.onException` liftIO (void (closeCursor cur))
  mMeta <- liftIO $ closeCursor cur
  case mMeta of
    Just meta -> pure (a, meta)
    Nothing   -> liftIO $ throwIO $ WrongMessageFormat "Stream closed without final QueryMeta"

-- | Like 'withQueryStream', operating directly inside 'BoltM'.
-- Inside an explicit transaction (Bolt 4+), secondary 'BoltM' queries may be
-- executed inside the callback between chunks or records.
withBoltStream
  :: HasCallStack
  => StreamOptions
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream BoltM -> BoltM a)
  -> BoltM (a, QueryMeta)
withBoltStream opts cypher params action = do
  conn <- askConnection
  withQueryStream opts conn cypher params action

-- | Like 'withQueryStream', acquiring and releasing a pooled connection.
-- Because early stop sends Bolt @DISCARD@, the connection is returned to the
-- pool healthy and reusable even if the callback stops early.
withPoolStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> BoltPool
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withPoolStream opts pool cypher params action = MC.mask $ \restore -> do
  coc <- liftIO $ acquireConnection pool
  res <- restore (withQueryStream opts (cocConnection coc) cypher params action)
           `MC.onException` liftIO (releaseIfReady coc)
  liftIO $ releaseIfReady coc
  pure res

-- | Like 'withQueryStream', using a 'RoutingPool' with the given 'AccessMode'.
withRoutingStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> RoutingPool
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withRoutingStream opts rp mode cypher params action = MC.mask $ \restore -> do
  coc <- liftIO $ acquireRoutingConnection rp mode
  res <- restore (withQueryStreamWithMode opts (cocConnection coc) mode cypher params action)
           `MC.onException` liftIO (releaseIfReady coc)
  liftIO $ releaseIfReady coc
  pure res

-- | Like 'withQueryStream', running inside a managed 'Session' transaction
-- with bookmark propagation. Commits if the callback returns normally (even
-- after early stream stop via @DISCARD@) and rolls back on exception.
withSessionStream
  :: (HasCallStack, MonadIO m, MonadMask m)
  => StreamOptions
  -> Session
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStream opts Session{sPool, sBookmarks, sConfig, sTelemetrySent} mode cypher params action =
  MC.mask $ \restore -> do
    coc <- liftIO $ acquireSessionTx sPool sBookmarks sConfig mode
    let conn = cocConnection coc
    res <- restore (withQueryStream opts conn cypher params action)
             `MC.onException` liftIO (rollbackAndRelease coc)
    liftIO $ commitAndRelease sBookmarks sTelemetrySent coc
    pure res


-- ---------------------------------------------------------------------------
-- Bare connection streaming
-- ---------------------------------------------------------------------------

-- | Run a Cypher query and return results as a stream of records.
--
-- Records are fetched in Bolt @PULL@ batches without buffering the entire
-- result set in memory. Must be called in @Ready@ or @TXready@ state.
--
-- Note: because the caller retains ownership of @conn@, bare 'queryStream'
-- does not attach a GC finalizer that writes to @conn@ asynchronously. If you
-- may stop consuming early (e.g. via @Stream.take@) and reuse @conn@
-- afterwards, use 'withQueryStream' or 'withBoltStream' for deterministic
-- synchronous @DISCARD@.
queryStream :: (HasCallStack, MonadIO m) => Connection -> Text -> IO (Stream m Record)
queryStream conn cypher = queryStreamP conn cypher H.empty

-- | Run a parameterised Cypher query and return results as a stream.
queryStreamP :: (HasCallStack, MonadIO m) => Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m Record)
queryStreamP conn cypher params = do
  cur <- openCursor defaultStreamOptions conn cypher params
  pure $ rsRecords (cursorResultStream cur)

-- | Run a Cypher query and decode each record using a 'RowDecoder'.
-- Throws 'Database.Bolty.Decode.DecodeError' on decode failure (synchronously
-- discarding remaining server-side rows first so the connection stays healthy).
queryStreamAs :: (HasCallStack, MonadIO m) => RowDecoder a -> Connection -> Text -> IO (Stream m a)
queryStreamAs decoder conn cypher = queryStreamPAs decoder conn cypher H.empty

-- | Run a parameterised Cypher query and decode each record using a 'RowDecoder'.
-- Throws 'Database.Bolty.Decode.DecodeError' on decode failure (synchronously
-- discarding remaining server-side rows first so the connection stays healthy).
queryStreamPAs
  :: (HasCallStack, MonadIO m)
  => RowDecoder a -> Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m a)
queryStreamPAs decoder conn cypher params = do
  cur <- openCursor defaultStreamOptions conn cypher params
  let rs = cursorResultStream cur
  pure $ Stream.mapM (\rec -> liftIO $ decodeOrThrow decoder (rsFields rs) rec `onException` void (closeCursor cur)) (rsRecords rs)

-- | Like 'queryStreamPAs', yielding @'Either' 'DecodeError' a@ per record so
-- callers can handle malformed rows without aborting the stream.
queryStreamPAsEither
  :: (HasCallStack, MonadIO m)
  => RowDecoder a -> Connection -> Text -> H.HashMap Text PS.Ps -> IO (Stream m (Either DecodeError a))
queryStreamPAsEither decoder conn cypher params = do
  cur <- openCursor defaultStreamOptions conn cypher params
  let rs = cursorResultStream cur
  pure $ decodeStreamEither decoder (rsFields rs) (rsRecords rs)


-- ---------------------------------------------------------------------------
-- Low-level streaming (backwards-compatible)
-- ---------------------------------------------------------------------------

-- | Pull state machine.  @NeedPull@ means we need to send a new PULL
-- message to the server.  @Done@ means the result set is exhausted.
type PullState :: Type
data PullState = NeedPull | Done

-- | Stream records from an in-progress PULL.
--
-- Expects the connection to be in @Streaming@ or @TXstreaming@ state
-- (i.e. after a low-level @requestResponseRunIO@ has been sent and acknowledged).
-- Sends PULL messages and yields each 'Record' as it arrives. When the server
-- signals completion, the state transitions back to @Ready@ / @TXready@.
pullStream :: HasCallStack => Connection -> IO (Stream IO Record)
pullStream conn = do
  P.requireStateIO conn [Streaming, TXstreaming] "PULL"
  let pull = Pull { n = conn.fetchSize, qid = Nothing }
  P.flushIO conn $ RPull pull
  pure $ Stream.unfoldrM (step conn) NeedPull
  where
    step :: HasCallStack => Connection -> PullState -> IO (Maybe (Record, PullState))
    step _ Done = pure Nothing
    step c NeedPull = do
      response <- P.fetchIO c
      case response of
        RRecord record ->
          pure $ Just (record, NeedPull)

        RSuccess meta -> do
          let hasMore = case H.lookup "has_more" meta of
                          Just hm -> case PS.fromPs hm of
                            Success True -> True
                            _            -> False
                          Nothing -> False
          if hasMore then do
            let pull = Pull { n = c.fetchSize, qid = Nothing }
            P.flushIO c $ RPull pull
            step c NeedPull
          else do
            st <- P.getState c
            P.setState c $ case st of
              TXstreaming -> TXready
              _           -> Ready
            pure Nothing

        RIgnored -> do
          P.safeReset c
          throwIO ResponseErrorIgnored

        RFailure Failure{code, message} -> do
          st <- P.getState c
          P.setState c Failed
          case st of
            TXstreaming -> pure ()
            _           -> P.safeReset c
          throwIO $ ResponseErrorFailure code message


-- ---------------------------------------------------------------------------
-- Pool-based streaming (bracketIO + DISCARD)
-- ---------------------------------------------------------------------------

-- | Return a pooled connection only if it finished cleanly in 'Ready' state;
-- otherwise destroy it so a broken connection never poisons the pool.
releaseIfReady :: CheckedOutConnection -> IO ()
releaseIfReady coc = do
  st <- P.getState (cocConnection coc)
  if st == Ready
    then releaseConnection coc
    else releaseConnectionOnError coc

acquirePoolCursor
  :: HasCallStack
  => StreamOptions -> BoltPool -> Text -> H.HashMap Text PS.Ps
  -> IO (CheckedOutConnection, Cursor, IORef Bool)
acquirePoolCursor opts pool cypher params = mask_ $ do
  coc <- acquireConnection pool
  cur <- openCursor opts (cocConnection coc) cypher params
           `onException` releaseIfReady coc
  releasedRef <- newIORef False
  pure (coc, cur, releasedRef)

releasePoolCursor :: (CheckedOutConnection, Cursor, IORef Bool) -> IO ()
releasePoolCursor (coc, cur, releasedRef) = mask_ $ do
  alreadyReleased <- atomicModifyIORef' releasedRef (\r -> (True, r))
  unless alreadyReleased $
    void (closeCursor cur) `finally` releaseIfReady coc

-- | Run a streaming query using a pooled connection. The connection is
-- checked out when the stream starts and returned (after @DISCARD@ if stopped
-- early) when it finishes.
--
-- Note: on early stop (e.g. @Stream.take@), @Stream.bracketIO@ defers cleanup
-- to garbage collection; prefer 'withPoolStream' when you need immediate,
-- deterministic @DISCARD@ and connection return on early exit.
poolStream :: (HasCallStack, MonadIO m, MonadCatch m) => BoltPool -> Text -> Stream m Record
poolStream pool cypher = poolStreamP pool cypher H.empty

-- | Like 'poolStream' but with query parameters.
poolStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m Record
poolStreamP pool cypher params =
  Stream.bracketIO
    (acquirePoolCursor defaultStreamOptions pool cypher params)
    releasePoolCursor
    (\(_, cur, _) -> rsRecords (cursorResultStream cur))

-- | Like 'poolStream' but decodes each record using a 'RowDecoder'.
poolStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> BoltPool -> Text -> Stream m a
poolStreamAs decoder pool cypher = poolStreamPAs decoder pool cypher H.empty

-- | Like 'poolStreamP' but decodes each record using a 'RowDecoder'.
poolStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m a
poolStreamPAs decoder pool cypher params =
  Stream.bracketIO
    (acquirePoolCursor defaultStreamOptions pool cypher params)
    releasePoolCursor
    (\(_, cur, _) ->
       let rs = cursorResultStream cur
       in decodeStream decoder (rsFields rs) (rsRecords rs))

-- | Like 'poolStreamPAs', yielding @'Either' 'DecodeError' a@ per record so
-- callers can handle malformed rows without aborting the stream.
poolStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
poolStreamPAsEither decoder pool cypher params =
  Stream.bracketIO
    (acquirePoolCursor defaultStreamOptions pool cypher params)
    releasePoolCursor
    (\(_, cur, _) ->
       let rs = cursorResultStream cur
       in decodeStreamEither decoder (rsFields rs) (rsRecords rs))

-- | Like 'poolStreamP', yielding each Bolt @PULL@ batch as a non-empty
-- @V.Vector Record@ with configurable 'StreamOptions'.
poolChunkStreamP
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => StreamOptions -> BoltPool -> Text -> H.HashMap Text PS.Ps -> Stream m (V.Vector Record)
poolChunkStreamP opts pool cypher params =
  Stream.bracketIO
    (acquirePoolCursor opts pool cypher params)
    releasePoolCursor
    (\(_, cur, _) -> rsChunks (cursorResultStream cur))


-- ---------------------------------------------------------------------------
-- Routing pool streaming (bracketIO + DISCARD)
-- ---------------------------------------------------------------------------

acquireRoutingCursor
  :: HasCallStack
  => StreamOptions -> RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps
  -> IO (CheckedOutConnection, Cursor, IORef Bool)
acquireRoutingCursor opts rp mode cypher params = mask_ $ do
  coc <- acquireRoutingConnection rp mode
  cur <- openCursorWithMode opts (cocConnection coc) mode cypher params
           `onException` releaseIfReady coc
  releasedRef <- newIORef False
  pure (coc, cur, releasedRef)

-- | Run a streaming query using a routing pool. Automatically selects
-- a server based on the access mode (read replica or leader).
routingStream :: (HasCallStack, MonadIO m, MonadCatch m) => RoutingPool -> AccessMode -> Text -> Stream m Record
routingStream rp mode cypher = routingStreamP rp mode cypher H.empty

-- | Like 'routingStream' but with query parameters.
routingStreamP
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m Record
routingStreamP rp mode cypher params =
  Stream.bracketIO
    (acquireRoutingCursor defaultStreamOptions rp mode cypher params)
    releasePoolCursor
    (\(_, cur, _) -> rsRecords (cursorResultStream cur))

-- | Like 'routingStream' but decodes each record using a 'RowDecoder'.
routingStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> RoutingPool -> AccessMode -> Text -> Stream m a
routingStreamAs decoder rp mode cypher = routingStreamPAs decoder rp mode cypher H.empty

-- | Like 'routingStreamP' but decodes each record using a 'RowDecoder'.
routingStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m a
routingStreamPAs decoder rp mode cypher params =
  Stream.bracketIO
    (acquireRoutingCursor defaultStreamOptions rp mode cypher params)
    releasePoolCursor
    (\(_, cur, _) ->
       let rs = cursorResultStream cur
       in decodeStream decoder (rsFields rs) (rsRecords rs))

-- | Like 'routingStreamPAs', yielding @'Either' 'DecodeError' a@ per record.
routingStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> RoutingPool -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
routingStreamPAsEither decoder rp mode cypher params =
  Stream.bracketIO
    (acquireRoutingCursor defaultStreamOptions rp mode cypher params)
    releasePoolCursor
    (\(_, cur, _) ->
       let rs = cursorResultStream cur
       in decodeStreamEither decoder (rsFields rs) (rsRecords rs))


-- ---------------------------------------------------------------------------
-- Session streaming (bracketIO with BEGIN/COMMIT + DISCARD/ROLLBACK)
-- ---------------------------------------------------------------------------

-- | Run a streaming read query inside a managed transaction.
-- Handles BEGIN, COMMIT, bookmark propagation, and connection lifecycle.
sessionReadStream :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> Stream m Record
sessionReadStream session cypher = sessionReadStreamP session cypher H.empty

-- | Like 'sessionReadStream' but with query parameters.
sessionReadStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionReadStreamP session cypher params =
  sessionStreamRaw session ReadAccess cypher params

-- | Run a streaming write query inside a managed transaction.
sessionWriteStream :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> Stream m Record
sessionWriteStream session cypher = sessionWriteStreamP session cypher H.empty

-- | Like 'sessionWriteStream' but with query parameters.
sessionWriteStreamP :: (HasCallStack, MonadIO m, MonadCatch m) => Session -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionWriteStreamP session cypher params =
  sessionStreamRaw session WriteAccess cypher params

-- | Like 'sessionReadStream' but decodes each record using a 'RowDecoder'.
sessionReadStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> Session -> Text -> Stream m a
sessionReadStreamAs decoder session cypher =
  sessionReadStreamPAs decoder session cypher H.empty

-- | Like 'sessionReadStreamP' but decodes each record using a 'RowDecoder'.
sessionReadStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionReadStreamPAs decoder session cypher params =
  sessionStreamDecoded decoder session ReadAccess cypher params

-- | Like 'sessionReadStreamPAs', yielding @'Either' 'DecodeError' a@ per record.
sessionReadStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionReadStreamPAsEither decoder session cypher params =
  sessionStreamDecodedEither decoder session ReadAccess cypher params

-- | Like 'sessionWriteStream' but decodes each record using a 'RowDecoder'.
sessionWriteStreamAs :: (HasCallStack, MonadIO m, MonadCatch m) => RowDecoder a -> Session -> Text -> Stream m a
sessionWriteStreamAs decoder session cypher =
  sessionWriteStreamPAs decoder session cypher H.empty

-- | Like 'sessionWriteStreamP' but decodes each record using a 'RowDecoder'.
sessionWriteStreamPAs
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionWriteStreamPAs decoder session cypher params =
  sessionStreamDecoded decoder session WriteAccess cypher params

-- | Like 'sessionWriteStreamPAs', yielding @'Either' 'DecodeError' a@ per record.
sessionWriteStreamPAsEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionWriteStreamPAsEither decoder session cypher params =
  sessionStreamDecodedEither decoder session WriteAccess cypher params

-- | Internal: session streaming for raw records.
sessionStreamRaw
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => Session -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m Record
sessionStreamRaw Session{sPool, sBookmarks, sConfig, sTelemetrySent} mode cypher params =
  Stream.bracketIO
    (sessionAcquireCursor sPool sBookmarks sConfig mode cypher params)
    (sessionCleanupCursor sBookmarks sTelemetrySent)
    (\(_, cur, completedRef, _) ->
       Stream.append
         (rsRecords (cursorResultStream cur))
         (Stream.concatEffect (liftIO (writeIORef completedRef True) >> pure Stream.nil)))

-- | Internal: session streaming with strict record decoding.
sessionStreamDecoded
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m a
sessionStreamDecoded decoder Session{sPool, sBookmarks, sConfig, sTelemetrySent} mode cypher params =
  Stream.bracketIO
    (sessionAcquireCursor sPool sBookmarks sConfig mode cypher params)
    (sessionCleanupCursor sBookmarks sTelemetrySent)
    (\(_, cur, completedRef, _) ->
       let rs = cursorResultStream cur
       in Stream.append
            (decodeStream decoder (rsFields rs) (rsRecords rs))
            (Stream.concatEffect (liftIO (writeIORef completedRef True) >> pure Stream.nil)))

-- | Internal: session streaming with tolerant Either record decoding.
sessionStreamDecodedEither
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => RowDecoder a -> Session -> AccessMode -> Text -> H.HashMap Text PS.Ps -> Stream m (Either DecodeError a)
sessionStreamDecodedEither decoder Session{sPool, sBookmarks, sConfig, sTelemetrySent} mode cypher params =
  Stream.bracketIO
    (sessionAcquireCursor sPool sBookmarks sConfig mode cypher params)
    (sessionCleanupCursor sBookmarks sTelemetrySent)
    (\(_, cur, completedRef, _) ->
       let rs = cursorResultStream cur
       in Stream.append
            (decodeStreamEither decoder (rsFields rs) (rsRecords rs))
            (Stream.concatEffect (liftIO (writeIORef completedRef True) >> pure Stream.nil)))

-- | Acquire a session connection and begin a transaction.
acquireSessionTx :: SessionPool -> BookmarkManager -> SessionConfig -> AccessMode -> IO CheckedOutConnection
acquireSessionTx sPool sBookmarks sConfig mode = mask_ $ do
  let db = sessionDatabase sConfig
  bms <- getBookmarks sBookmarks
  coc <- acquireSessionConnection sPool mode
  let conn = cocConnection coc
  (P.beginTx conn $ Begin (V.fromList bms) Nothing H.empty mode db Nothing)
    `onException` releaseConnectionOnError coc
  pure coc

-- | Acquire a session connection, begin a transaction, and open the query cursor.
sessionAcquireCursor
  :: HasCallStack
  => SessionPool -> BookmarkManager -> SessionConfig -> AccessMode -> Text -> H.HashMap Text PS.Ps
  -> IO (CheckedOutConnection, Cursor, IORef Bool, IORef Bool)
sessionAcquireCursor sPool sBookmarks sConfig mode cypher params = mask_ $ do
  coc <- acquireSessionTx sPool sBookmarks sConfig mode
  cur <- openCursor defaultStreamOptions (cocConnection coc) cypher params
           `onException` rollbackAndRelease coc
  completedRef <- newIORef False
  releasedRef  <- newIORef False
  pure (coc, cur, completedRef, releasedRef)

-- | Close the cursor (sending DISCARD if stopped early), then commit if the
-- stream ran to completion or roll back cleanly otherwise. Idempotent.
sessionCleanupCursor
  :: BookmarkManager -> IORef Bool -> (CheckedOutConnection, Cursor, IORef Bool, IORef Bool) -> IO ()
sessionCleanupCursor sBookmarks sTelemetrySent (coc, cur, completedRef, releasedRef) = mask_ $ do
  alreadyReleased <- atomicModifyIORef' releasedRef (\r -> (True, r))
  unless alreadyReleased $ do
    void (closeCursor cur) `onException` releaseConnectionOnError coc
    let conn = cocConnection coc
    completed <- readIORef completedRef
    st <- P.getState conn
    if completed && st == TXready
      then commitAndRelease sBookmarks sTelemetrySent coc
      else rollbackAndRelease coc

commitAndRelease :: BookmarkManager -> IORef Bool -> CheckedOutConnection -> IO ()
commitAndRelease sBookmarks sTelemetrySent coc = mask_ $ do
  let conn = cocConnection coc
  result <- try @SomeException $ do
    mbBookmark <- P.commitTx conn
    case mbBookmark of
      Just bm -> updateBookmark sBookmarks bm
      Nothing -> pure ()
    alreadySent <- atomicModifyIORef' sTelemetrySent (\s -> (True, s))
    unless alreadySent $
      void $ trySync (P.sendTelemetry conn ManagedTransactions)
  case result of
    Right () -> releaseConnection coc
    Left err -> do
      P.tryRollback conn `onException` releaseConnectionOnError coc
      releaseIfReady coc
      throwIO err

rollbackAndRelease :: CheckedOutConnection -> IO ()
rollbackAndRelease coc = mask_ $ do
  let conn = cocConnection coc
  st <- P.getState conn
  if st == TXready
    then do
      rbRes <- trySync (P.rollbackTx conn) `onException` releaseConnectionOnError coc
      case rbRes of
        Right () -> releaseIfReady coc
        Left _   -> releaseConnectionOnError coc
    else do
      P.tryRollback conn `onException` releaseConnectionOnError coc
      releaseIfReady coc

-- | Acquire a connection based on session pool type.
acquireSessionConnection :: SessionPool -> AccessMode -> IO CheckedOutConnection
acquireSessionConnection (DirectPool pool) _mode = acquireConnection pool
acquireSessionConnection (RoutedPool rp) mode = acquireRoutingConnection rp mode

-- | Extract the database field from SessionConfig (avoids ambiguous record access).
sessionDatabase :: SessionConfig -> Maybe Text
sessionDatabase SessionConfig{database} = database


-- ---------------------------------------------------------------------------
-- Batched streaming writes (UNWIND sink)
-- ---------------------------------------------------------------------------

-- | Consume a stream of PackStream values in fixed-size batches, executing
-- @cypher@ once per batch with the batch list bound to @paramName@.
--
-- Returns the total number of elements written across all batches.
-- Throws 'WrongMessageFormat' if @batchSize <= 0@.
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

-- | Strict batch accumulator for 'writeBatchesP' so long streams run in
-- constant O(batchSize) space without accumulating lazy addition thunks.
type BatchAcc :: Type
data BatchAcc = BatchAcc !Int ![PS.Ps] !Int

-- | Like 'writeBatches', merging additional static parameters into each batch
-- execution (the batch parameter @paramName@ overrides any key of the same name).
writeBatchesP
  :: (HasCallStack, MonadIO m)
  => Int
  -> Connection
  -> Text
  -> Text
  -> H.HashMap Text PS.Ps
  -> Stream m PS.Ps
  -> m Int
writeBatchesP batchSize conn cypher paramName extraParams stream = do
  if batchSize <= 0
    then liftIO $ throwIO $ WrongMessageFormat "writeBatches batchSize must be > 0"
    else pure ()
  BatchAcc remCount revRem written <-
    Stream.fold (Fold.foldlM' step (pure (BatchAcc 0 [] 0))) stream
  if remCount > 0
    then do
      flushBatch revRem
      pure (written + remCount)
    else pure written
  where
    flushBatch revItems =
      let batchPs = PS.PsList (V.fromList (reverse revItems))
          params  = H.insert paramName batchPs extraParams
      in liftIO $ void $ queryPIO' conn cypher params

    step (BatchAcc n acc total) x =
      let !n'  = n + 1
          acc' = x : acc
      in if n' >= batchSize
           then do
             flushBatch acc'
             pure $! BatchAcc 0 [] (total + n')
           else pure $! BatchAcc n' acc' total
