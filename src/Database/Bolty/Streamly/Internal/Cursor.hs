-- | Internal cursor engine, stream decoders, and low-level PULL streaming.
-- Not part of the public API.
module Database.Bolty.Streamly.Internal.Cursor
  ( ResultStream(..)
    -- * Composable stream decoders
  , decodeStreamEither
  , decodeStream
  , decodeChunkStreamEither
  , decodeChunkStream
  , decodeOrThrowM
    -- * Routing invalidation helper
  , maybeInvalidateOnErr
    -- * Cursor lifecycle
  , Cursor(..)
  , requestRunStreamWithModeDbIO
  , openCursor
  , openCursorWithModeDb
  , pullNextChunk
  , closeCursorDetailed
  , closeCursor
  , cursorResultStreamWithLift
  , cursorResultStream
  , withQueryStreamWithLift
    -- * Low-level streaming
  , pullStream
  ) where

import           Control.Exception               (SomeException, fromException, mask, mask_,
                                                  onException, throwIO, toException)
import           Control.Monad                   (unless, void, when)
import           Control.Monad.Catch             (MonadMask, MonadThrow)
import qualified Control.Monad.Catch             as MC
import           Control.Monad.IO.Class          (MonadIO, liftIO)
import           Data.Either                     (fromRight)
import           Data.Foldable                   (forM_)
import qualified Data.HashMap.Lazy               as H
import           Data.Int                        (Int64)
import           Data.IORef                      (IORef, newIORef, readIORef, writeIORef)
import           Data.Kind                       (Type)
import           Data.Maybe                      (fromMaybe)
import qualified Data.PackStream.Ps              as PS
import           Data.PackStream.Result          (Result(..))
import           Data.Text                       (Text)
import qualified Data.Vector                     as V
import           Data.Word                       (Word64)
import           GHC.Clock                       (getMonotonicTimeNSec)
import           GHC.Stack                       (HasCallStack)
import           Streamly.Data.Stream            (Stream)
import qualified Streamly.Data.Stream            as Stream
import qualified Streamly.Data.Unfold            as Unfold

import           Database.Bolty.AccessMode       (AccessMode(..))
import           Database.Bolty.Connection       (fireErrorLogger, requestDiscardIO,
                                                  requestPullBatchIO,
                                                  requestRunStreamWithModeIO)
import qualified Database.Bolty.Connection.Pipe  as P
import           Database.Bolty.Connection.Type  (Connection(..), Error(..), ServerState(..),
                                                  isRoutingError)
import           Database.Bolty.Decode           (DecodeError, RowDecoder, decodeRow)
import           Database.Bolty.Logging          (QueryLog(..))
import           Database.Bolty.Message.Request  (Pull(..), Request(..),
                                                  RunAutoCommitTransaction(..),
                                                  RunExplicitTransaction(..), defaultRunExtra)
import           Database.Bolty.Message.Response (Failure(..), QueryMeta(..), Response(..),
                                                  SuccessRun, makeResponseRunAutoCommitTransaction,
                                                  successFields, successQid, successTFirst)
import           Database.Bolty.Record           (Record)


-- ---------------------------------------------------------------------------
-- Result handle
-- ---------------------------------------------------------------------------

-- | Handle to an open streaming query, exposing column headers and both
-- batch-level and row-level streams.
--
-- * Both 'rsChunks' and 'rsRecords' draw from the same stateful Bolt cursor:
--   consume one or the other (not both), and consume it at most once (a second
--   fold over the same stream yields empty rather than re-running the query).
-- * Do __not__ let t'ResultStream' (or 'rsChunks' \/ 'rsRecords') escape the
--   enclosing bracket callback; the cursor is closed and discarded on bracket
--   exit, so folding an escaped stream afterwards yields empty.
type ResultStream :: (Type -> Type) -> Type
type role ResultStream nominal
data ResultStream m = ResultStream
  { rsFields  :: !(V.Vector Text)
  -- ^ Column names returned by Bolt @RUN@.
  , rsChunks  :: !(Stream m (V.Vector Record))
  -- ^ Single-pass stream of non-empty record batches (up to @fetchSize@ records per Bolt @PULL@).
  , rsRecords :: !(Stream m Record)
  -- ^ Single-pass stream of individual records flattened from 'rsChunks'.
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
--
-- Polymorphic in 'MonadThrow' so it composes inside both 'IO'\/'MonadIO'
-- stacks and pure @t'Database.Bolty.Bolty' :> es@ @effectful@ stacks (without
-- needing @IOE@).
--
-- @
-- Stream.fold Fold.toList (decodeStream (field \"n\" int64) (rsFields rs) (rsRecords rs))
-- @
decodeStream :: MonadThrow m => RowDecoder a -> V.Vector Text -> Stream m Record -> Stream m a
decodeStream decoder cols = Stream.mapM (decodeOrThrowM decoder cols)

-- | Decode each chunk of records into @V.Vector ('Either' 'DecodeError' a)@
-- so callers can inspect or log malformed rows without aborting the stream.
decodeChunkStreamEither
  :: Monad m
  => RowDecoder a -> V.Vector Text -> Stream m (V.Vector Record) -> Stream m (V.Vector (Either DecodeError a))
decodeChunkStreamEither decoder cols = fmap (V.map (decodeRow decoder cols))

-- | Decode each chunk of records, short-circuiting the chunk and throwing
-- 'DecodeError' on the first malformed row.
--
-- Polymorphic in 'MonadThrow' so it composes inside both 'IO'\/'MonadIO'
-- stacks and pure @t'Database.Bolty.Bolty' :> es@ @effectful@ stacks.
decodeChunkStream
  :: MonadThrow m
  => RowDecoder a -> V.Vector Text -> Stream m (V.Vector Record) -> Stream m (V.Vector a)
decodeChunkStream decoder cols = Stream.mapM (V.mapM (decodeOrThrowM decoder cols))

-- | Decode a single record, throwing 'DecodeError' via 'MonadThrow' on failure.
decodeOrThrowM :: MonadThrow m => RowDecoder a -> V.Vector Text -> Record -> m a
decodeOrThrowM decoder columns = either MC.throwM pure . decodeRow decoder columns


-- ---------------------------------------------------------------------------
-- Routing error invalidation helper
-- ---------------------------------------------------------------------------

-- | Invoke an optional routing-table invalidation hook when an exception
-- represents a stale-routing Neo4j error ('isRoutingError' or
-- 'RoutingTableError'). Swallows synchronous hook errors so the original
-- failure is never masked.
maybeInvalidateOnErr :: Maybe (IO ()) -> SomeException -> IO ()
maybeInvalidateOnErr Nothing _ = pure ()
maybeInvalidateOnErr (Just onInvalidate) e =
  case fromException @Error e of
    Just (RoutingTableError _)          -> void $ P.trySync onInvalidate
    Just err | isRoutingError err       -> void $ P.trySync onInvalidate
    _                                   -> pure ()


-- ---------------------------------------------------------------------------
-- Internal cursor engine (batch-drained PULL, qid, DISCARD, queryLogger)
-- ---------------------------------------------------------------------------

type CursorState :: Type
data CursorState = CursorState
  { csHasMore :: !Bool
  , csPulled  :: !Int
  , csMeta    :: !(Maybe QueryMeta)
  , csError   :: !(Maybe SomeException)
  , csClosed  :: !Bool
  }

type Cursor :: Type
data Cursor = Cursor
  { curConn         :: !Connection
  , curCypher       :: !Text
  , curParams       :: !(H.HashMap Text PS.Ps)
  , curRunResp      :: !SuccessRun
  , curIsExplicit   :: !Bool
  , curFetchSize    :: !Int64
  , curStartNs      :: !Word64
  , curStateRef     :: !(IORef CursorState)
  , curOnRoutingErr :: !(Maybe (IO ()))
  }

-- | Send Bolt @RUN@ for a streaming query with explicit 'AccessMode' and
-- optional target database (used for auto-commit queries; inside an explicit
-- transaction the transaction's own @BEGIN@ mode and database apply).
requestRunStreamWithModeDbIO
  :: HasCallStack
  => Connection -> AccessMode -> Maybe Text -> Text -> H.HashMap Text PS.Ps -> IO (SuccessRun, Bool)
requestRunStreamWithModeDbIO conn accessMode Nothing cypher params =
  requestRunStreamWithModeIO conn accessMode cypher params
requestRunStreamWithModeDbIO conn accessMode mDb@(Just _) cypher params =
  mask $ \restore -> do
    st <- P.getState conn
    P.requireStateIO conn [Ready, TXready] "RUN"
    let isExplicit = st == TXready
        request = if isExplicit
          then RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
          else RRunAutoCommitTransaction $
                 RunAutoCommitTransaction cypher params V.empty Nothing H.empty accessMode mDb Nothing
    response <- restore (P.sendRequestIO conn.rawConnection conn.timeout_milliseconds request
                         >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                  `onException` P.setState conn Defunct
    case response of
      RSuccess meta -> do
        P.setState conn $ if isExplicit then TXready else Streaming
        case makeResponseRunAutoCommitTransaction meta of
          Left err -> do
            P.setState conn Defunct
            throwIO $ WrongMessageFormat err
          Right v  -> pure (v, isExplicit)
      RIgnored -> handleFailedOrIgnored restore conn isExplicit ResponseErrorIgnored
      RFailure Failure{code, message} ->
        handleFailedOrIgnored restore conn isExplicit (ResponseErrorFailure code message)
      RRecord _ -> do
        P.setState conn Defunct
        throwIO ResponseErrorRecords
  where
    handleFailedOrIgnored :: (forall x. IO x -> IO x) -> Connection -> Bool -> Error -> IO (SuccessRun, Bool)
    handleFailedOrIgnored restore c isExplicit err = do
      P.setState c Failed
      unless isExplicit $ restore (P.safeReset c)
      throwIO err

openCursor :: HasCallStack => Maybe Int64 -> Connection -> Text -> H.HashMap Text PS.Ps -> IO Cursor
openCursor mFetchSize conn = openCursorWithModeDb mFetchSize conn WriteAccess Nothing Nothing

validateFetchSize :: Text -> Int64 -> IO ()
validateFetchSize label n
  | n == 0 || n < -1 = throwIO $ WrongMessageFormat (label <> " must be > 0 or -1")
  | otherwise        = pure ()

openCursorWithModeDb
  :: HasCallStack
  => Maybe Int64
  -> Connection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Text
  -> H.HashMap Text PS.Ps
  -> IO Cursor
openCursorWithModeDb mFetchSize conn accessMode mDb mOnRouteErr cypher params = do
  let fetchSz = fromMaybe conn.fetchSize mFetchSize
      fsLabel :: Text
      fsLabel = case mFetchSize of
        Just _  -> "StreamOptions soFetchSize"
        Nothing -> "Connection fetchSize"
  t0 <- getMonotonicTimeNSec
  runRes <- P.trySync $ do
    validateFetchSize fsLabel fetchSz
    requestRunStreamWithModeDbIO conn accessMode mDb cypher params
  (runResp, isExplicit) <- case runRes of
    Right v -> pure v
    Left err -> do
      t1 <- getMonotonicTimeNSec
      maybeInvalidateOnErr mOnRouteErr err
      fireErrorLogger conn cypher params err (t1 - t0)
      throwIO err
  ref <- newIORef CursorState
    { csHasMore = True
    , csPulled  = 0
    , csMeta    = Nothing
    , csError   = Nothing
    , csClosed  = False
    }
  pure Cursor
    { curConn         = conn
    , curCypher       = cypher
    , curParams       = params
    , curRunResp      = runResp
    , curIsExplicit   = isExplicit
    , curFetchSize    = fetchSz
    , curStartNs      = t0
    , curStateRef     = ref
    , curOnRoutingErr = mOnRouteErr
    }

-- | Fire 'queryLogger' and 'notificationHandler' independently, swallowing
-- synchronous callback exceptions from each hook so a throwing 'queryLogger'
-- never prevents 'notificationHandler' from running (async exceptions still
-- propagate).
fireStreamHooks
  :: Connection
  -> Text
  -> H.HashMap Text PS.Ps
  -> SuccessRun
  -> Int
  -> QueryMeta
  -> Word64
  -> IO ()
fireStreamHooks Connection{queryLogger, notificationHandler} cypher params runResp rowCount infos clientNs = do
  forM_ queryLogger $ \logger ->
    void $ P.trySync $
      logger QueryLog
        { qlCypher      = cypher
        , qlParameters  = params
        , qlRowCount    = rowCount
        , qlServerFirst = successTFirst runResp
        , qlServerLast  = t_last infos
        , qlClientTime  = fromIntegral clientNs / 1_000_000
        } infos
  forM_ notificationHandler $ \handler ->
    V.mapM_ (\notif -> void $ P.trySync (handler notif)) (parsedNotifications infos)

-- | Pull the next non-empty batch from the cursor, or 'Nothing' when exhausted.
-- Masked around wire completion and @curStateRef@ updates so an async exception
-- arriving right after the final batch cannot leave @curStateRef@ open and
-- trigger a spurious @DISCARD@ on an already-closed server cursor.
-- Wire I\/O inside 'requestPullBatchIO' remains interruptible under
-- @MaskedInterruptible@.
pullNextChunk :: HasCallStack => Cursor -> IO (Maybe (V.Vector Record))
pullNextChunk Cursor{curConn, curCypher, curParams, curRunResp, curIsExplicit, curFetchSize, curStartNs, curStateRef, curOnRoutingErr} =
  mask $ \restore ->
    let go = do
          st <- readIORef curStateRef
          if csClosed st || not (csHasMore st)
            then pure Nothing
            else do
              pullRes <- P.trySync $
                requestPullBatchIO curConn curFetchSize (successQid curRunResp) curIsExplicit
              (recs, hasMore, mMeta) <- case pullRes of
                Right v -> pure v
                Left err -> do
                  t1 <- getMonotonicTimeNSec
                  writeIORef curStateRef $! st { csHasMore = False, csError = Just err, csClosed = True }
                  maybeInvalidateOnErr curOnRoutingErr err
                  restore $ fireErrorLogger curConn curCypher curParams err (t1 - curStartNs)
                  throwIO err
              let !pulled' = csPulled st + V.length recs
              if hasMore
                then do
                  writeIORef curStateRef $! st { csHasMore = True, csPulled = pulled' }
                  if V.null recs
                    then restore (pure ()) >> go
                    else pure (Just recs)
                else do
                  t1 <- getMonotonicTimeNSec
                  writeIORef curStateRef $! CursorState
                    { csHasMore = False
                    , csPulled  = pulled'
                    , csMeta    = mMeta
                    , csError   = Nothing
                    , csClosed  = True
                    }
                  forM_ mMeta $ \meta ->
                    restore $
                      fireStreamHooks curConn curCypher curParams curRunResp pulled' meta (t1 - curStartNs)
                  if V.null recs
                    then pure Nothing
                    else pure (Just recs)
    in go

-- | Close the cursor cleanly, returning @Left err@ if Bolt @DISCARD@ failed,
-- if a prior @PULL@ error already closed the cursor without final metadata,
-- or if the connection is no longer in a discardable state, and
-- @Right (Maybe QueryMeta)@ otherwise.
--
-- The @logErrors@ flag controls whether a failed @DISCARD@ invokes
-- @queryErrorLogger@ (@True@ on normal callback exit, @False@ on
-- exception\/abort unwind so secondary cleanup errors are not logged).
closeCursorDetailed :: Bool -> Cursor -> IO (Either SomeException (Maybe QueryMeta))
closeCursorDetailed logErrors Cursor{curConn, curCypher, curParams, curRunResp, curIsExplicit, curStartNs, curStateRef, curOnRoutingErr} = mask_ $ do
  st <- readIORef curStateRef
  if csClosed st
    then case csError st of
      Just err -> pure (Left err)
      Nothing  -> pure (Right (csMeta st))
    else do
      connSt <- P.getState curConn
      let canDiscard = if curIsExplicit
            then connSt == TXready
            else connSt == Streaming
          finishErr :: SomeException -> IO () -> IO (Either SomeException (Maybe QueryMeta))
          finishErr err onState = do
            t1 <- getMonotonicTimeNSec
            writeIORef curStateRef $! st { csHasMore = False, csError = Just err, csClosed = True }
            onState
            when logErrors $
              fireErrorLogger curConn curCypher curParams err (t1 - curStartNs)
            pure (Left err)
      if canDiscard
        then do
          res <- P.trySync $ requestDiscardIO curConn (successQid curRunResp) curIsExplicit
          case res of
            Right meta -> do
              t1 <- getMonotonicTimeNSec
              writeIORef curStateRef $! st
                { csHasMore = False
                , csMeta    = Just meta
                , csClosed  = True
                }
              fireStreamHooks curConn curCypher curParams curRunResp (csPulled st) meta (t1 - curStartNs)
              pure (Right (Just meta))
            Left err ->
              finishErr err $ do
                stAfter <- P.getState curConn
                unless curIsExplicit $
                  when (stAfter == Streaming) $ P.setState curConn Defunct
                maybeInvalidateOnErr curOnRoutingErr err
        else
          finishErr (toException (InvalidState connSt "DISCARD")) $
            when (curIsExplicit && connSt == TXstreaming) $
              P.setState curConn Defunct

-- | Close the cursor cleanly on unwind, swallowing synchronous @DISCARD@
-- errors and suppressing secondary @queryErrorLogger@ entries so
-- exception\/abort cleanup paths never mask the primary exception.
closeCursor :: Cursor -> IO (Maybe QueryMeta)
closeCursor cur = fromRight Nothing <$> closeCursorDetailed False cur

cursorResultStreamWithLift :: forall m. Monad m => (forall x. IO x -> m x) -> Cursor -> ResultStream m
cursorResultStreamWithLift liftToM cur =
  let chunks :: Stream m (V.Vector Record)
      chunks = Stream.unfoldrM (\c -> liftToM (fmap (, c) <$> pullNextChunk c)) cur
      recs :: Stream m Record
      recs   = Stream.unfoldMany (Unfold.unfoldr V.uncons) chunks
  in ResultStream
       { rsFields  = successFields (curRunResp cur)
       , rsChunks  = chunks
       , rsRecords = recs
       }

cursorResultStream :: MonadIO m => Cursor -> ResultStream m
cursorResultStream = cursorResultStreamWithLift liftIO

-- | Bracketed query streaming parameterized by an @IO -> m@ lifting function
-- (@liftIO@ for 'MonadIO' callers, @unsafeEff_@ for pure @Bolty :> es@).
-- Uses @generalBracket@ so both exceptions and monadic aborts
-- (@ExceptT@\/@MaybeT@) deterministically discard the server cursor, while
-- propagating real @DISCARD@ failures on normal callback completion instead
-- of masking them with 'WrongMessageFormat'.
withQueryStreamWithLift
  :: (HasCallStack, MonadMask m)
  => (forall x. IO x -> m x)
  -> Maybe Int64
  -> Connection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withQueryStreamWithLift liftToM mFetchSize conn accessMode mDb mOnRouteErr cypher params action = do
  (a, closeRes) <- MC.generalBracket
    (liftToM $ openCursorWithModeDb mFetchSize conn accessMode mDb mOnRouteErr cypher params)
    (\cur exitCase -> case exitCase of
      MC.ExitCaseSuccess _   -> liftToM (closeCursorDetailed True cur)
      MC.ExitCaseException _ -> liftToM (void (closeCursor cur)) >> pure (Right Nothing)
      MC.ExitCaseAbort       -> liftToM (void (closeCursor cur)) >> pure (Right Nothing))
    (\cur -> action (cursorResultStreamWithLift liftToM cur))
  case closeRes of
    Right (Just meta) -> pure (a, meta)
    Left err          -> MC.throwM err
    Right Nothing     -> MC.throwM $ WrongMessageFormat "Stream closed without final QueryMeta"


-- ---------------------------------------------------------------------------
-- Low-level streaming (backwards-compatible)
-- ---------------------------------------------------------------------------

-- | Low-level stream of records from an in-progress Bolt @PULL@.
--
-- Expects the connection to be in @Streaming@ (e.g. after a low-level
-- auto-commit @RUN@ via 'Database.Bolty.Connection.requestRunStreamWithModeIO')
-- or @TXstreaming@ state (after a raw explicit-transaction @RUN@). Throws
-- 'WrongMessageFormat' if @conn.fetchSize@ is @0@ or @< -1@, and 'InvalidState'
-- if the connection is in another state.
--
-- Caveats (prefer 'Database.Bolty.Streamly.withQueryStream' for new code):
--
-- * Sends the first Bolt @PULL@ eagerly in 'IO' before returning the stream;
--   abandoning the stream or stopping early (e.g. @Stream.take@) does __not__
--   send @DISCARD@ and leaves unread @RECORD@ frames on the socket.
-- * Does __not__ fire @queryLogger@, @queryErrorLogger@, or @notificationHandler@.
-- * On @RFailure@\/@RIgnored@, auto-commit @Streaming@ connections run @RESET@
--   back to @Ready@, while @TXstreaming@ connections stay @Failed@ without
--   @RESET@; wire exceptions mark the connection @Defunct@ (preserving
--   @Disconnected@).
pullStream :: HasCallStack => Connection -> IO (Stream IO Record)
pullStream conn = do
  let fs = conn.fetchSize
  validateFetchSize "PULL fetchSize" fs
  P.requireStateIO conn [Streaming, TXstreaming] "PULL"
  P.flushIO conn $ RPull Pull { n = fs, qid = Nothing }
  pure $ Stream.unfoldrM (\() -> step conn) ()
  where
    markDefunctIfOpen :: Connection -> IO ()
    markDefunctIfOpen c = do
      st <- P.getState c
      when (st /= Disconnected) $ P.setState c Defunct

    failPull :: (forall x. IO x -> IO x) -> Connection -> Error -> IO a
    failPull restore c err = do
      st <- P.getState c
      P.setState c Failed
      unless (st == TXstreaming) $ restore (P.safeReset c)
      throwIO err

    step :: HasCallStack => Connection -> IO (Maybe (Record, ()))
    step c = mask $ \restore ->
      let go = do
            response <- restore (P.fetchIO c) `onException` markDefunctIfOpen c
            case response of
              RRecord record ->
                pure $ Just (record, ())

              RSuccess meta -> do
                let hasMore = case H.lookup "has_more" meta of
                                Just hm -> case PS.fromPs hm of
                                  Success True -> True
                                  _            -> False
                                Nothing -> False
                if hasMore
                  then do
                    restore (P.flushIO c $ RPull Pull { n = c.fetchSize, qid = Nothing })
                      `onException` markDefunctIfOpen c
                    go
                  else do
                    st <- P.getState c
                    P.setState c $ case st of
                      TXstreaming -> TXready
                      _           -> Ready
                    pure Nothing

              RIgnored ->
                failPull restore c ResponseErrorIgnored

              RFailure Failure{code, message} ->
                failPull restore c (ResponseErrorFailure code message)
      in go
