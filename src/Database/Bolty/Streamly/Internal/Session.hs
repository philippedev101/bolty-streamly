-- | Internal pool, routing, and session streaming helpers.
-- Not part of the public API.
module Database.Bolty.Streamly.Internal.Session
  ( -- * Bracketed streaming helpers
    withPoolStreamFetch
  , withRoutingStreamFetch
  , withSessionStreamFetch
    -- * Unbracketed bracketIO stream helpers
  , withPoolBracketStream
  , withRoutingBracketStream
  , withSessionBracketStream
  ) where

import           Control.Exception                       (SomeAsyncException, SomeException,
                                                          finally, fromException, mask, mask_,
                                                          onException, throwIO, try)
import           Control.Monad                           (unless, void)
import           Control.Monad.Catch                     (MonadCatch, MonadMask)
import qualified Control.Monad.Catch                     as MC
import           Control.Monad.IO.Class                  (MonadIO, liftIO)
import           Data.Foldable                           (forM_)
import qualified Data.HashMap.Lazy                       as H
import           Data.Int                                (Int64)
import           Data.IORef                              (IORef, atomicModifyIORef', newIORef,
                                                          readIORef, writeIORef)
import qualified Data.PackStream.Ps                      as PS
import           Data.Text                               (Text)
import qualified Data.Vector                             as V
import           GHC.Stack                               (HasCallStack)
import           Streamly.Data.Stream                    (Stream)
import qualified Streamly.Data.Stream                    as Stream

import           Database.Bolty.AccessMode               (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe          as P
import           Database.Bolty.Connection.Type          (Error(RoutingTableError), ServerState(..))
import           Database.Bolty.Message.Request          (Begin(Begin), TelemetryApi(..))
import           Database.Bolty.Message.Response         (QueryMeta)
import           Database.Bolty.Pool                     (BoltPool, CheckedOutConnection,
                                                          PreBeginUnavailable(..),
                                                          acquireConnection, cocConnection,
                                                          isConnectionError, releaseConnection,
                                                          releaseConnectionOnError, retryTxLoop)
import           Database.Bolty.Routing                  (RoutingPool, acquireRoutingConnection,
                                                          invalidateRoutingTable, rpRoutingDb)
import           Database.Bolty.Session                  (BookmarkManager, Session,
                                                          SessionConfig(..), SessionPool(..),
                                                          getBookmarks, sBookmarks, sConfig,
                                                          sPool, sRetry, sTelemetrySent,
                                                          updateBookmark)
import           Database.Bolty.Streamly.Internal.Cursor


-- ---------------------------------------------------------------------------
-- Bracketed pool, routing, and session streaming (MC.bracket / generalBracket)
-- ---------------------------------------------------------------------------

withCheckedOutStreamFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => IO CheckedOutConnection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Maybe Int64
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withCheckedOutStreamFetch acquireCoc mode mDb mOnRouteErr mFetchSize cypher params action =
  MC.bracket
    (liftIO acquireCoc)
    (liftIO . releaseConnection)
    (\coc ->
       withQueryStreamWithLift
         liftIO
         mFetchSize
         (cocConnection coc)
         mode
         mDb
         mOnRouteErr
         cypher
         params
         action)

withPoolStreamFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => Maybe Int64
  -> BoltPool
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withPoolStreamFetch mFetchSize pool =
  withCheckedOutStreamFetch (acquireConnection pool) WriteAccess Nothing Nothing mFetchSize

withRoutingStreamFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => Maybe Int64
  -> RoutingPool
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withRoutingStreamFetch mFetchSize rp mode =
  withCheckedOutStreamFetch
    (acquireRoutingConnection rp mode)
    mode
    (rpRoutingDb rp)
    (Just (invalidateRoutingTable rp))
    mFetchSize

withSessionStreamFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => Maybe Int64
  -> Session
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStreamFetch mFetchSize sess mode cypher params action =
  fst <$> MC.generalBracket
    (liftIO $ acquireSessionTx sess mode)
    (\coc exitCase -> case exitCase of
      MC.ExitCaseSuccess _ ->
        liftIO $ commitAndRelease (sBookmarks sess) (sTelemetrySent sess) (sessionRoutingInvalidator (sPool sess)) coc
      MC.ExitCaseException _ ->
        liftIO $ rollbackOnAbortAndRelease coc
      MC.ExitCaseAbort ->
        liftIO $ rollbackOnAbortAndRelease coc)
    (\coc ->
       withQueryStreamWithLift
         liftIO
         mFetchSize
         (cocConnection coc)
         WriteAccess
         Nothing
         (sessionRoutingInvalidator (sPool sess))
         cypher
         params
         action)


-- ---------------------------------------------------------------------------
-- Unbracketed pool, routing, and session streaming (Stream.bracketIO)
-- ---------------------------------------------------------------------------

acquireCheckedOutCursor
  :: HasCallStack
  => IO CheckedOutConnection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Maybe Int64
  -> Text
  -> H.HashMap Text PS.Ps
  -> IO (CheckedOutConnection, Cursor, IORef Bool)
acquireCheckedOutCursor acquireCoc mode mDb mOnRouteErr mFetchSize cypher params = mask $ \restore -> do
  coc <- acquireCoc
  cur <- restore (openCursorWithModeDb mFetchSize (cocConnection coc) mode mDb mOnRouteErr cypher params)
           `onException` releaseConnection coc
  releasedRef <- newIORef False
  pure (coc, cur, releasedRef)

releasePoolCursor :: (CheckedOutConnection, Cursor, IORef Bool) -> IO ()
releasePoolCursor (coc, cur, releasedRef) = mask_ $ do
  alreadyReleased <- atomicModifyIORef' releasedRef (\r -> (True, r))
  unless alreadyReleased $
    void (closeCursor cur) `finally` releaseConnection coc

withCheckedOutBracketStream
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => IO CheckedOutConnection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Maybe Int64
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> Stream m a)
  -> Stream m a
withCheckedOutBracketStream acquireCoc mode mDb mOnRouteErr mFetchSize cypher params project =
  Stream.bracketIO
    (acquireCheckedOutCursor acquireCoc mode mDb mOnRouteErr mFetchSize cypher params)
    releasePoolCursor
    (\(_, cur, _) -> project (cursorResultStream cur))

withPoolBracketStream
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => Maybe Int64
  -> BoltPool
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> Stream m a)
  -> Stream m a
withPoolBracketStream mFetchSize pool =
  withCheckedOutBracketStream (acquireConnection pool) WriteAccess Nothing Nothing mFetchSize

withRoutingBracketStream
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => Maybe Int64
  -> RoutingPool
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> Stream m a)
  -> Stream m a
withRoutingBracketStream mFetchSize rp mode =
  withCheckedOutBracketStream
    (acquireRoutingConnection rp mode)
    mode
    (rpRoutingDb rp)
    (Just (invalidateRoutingTable rp))
    mFetchSize

withSessionBracketStream
  :: (HasCallStack, MonadIO m, MonadCatch m)
  => Session
  -> AccessMode
  -> Text
  -> H.HashMap Text PS.Ps
  -> (ResultStream m -> Stream m a)
  -> Stream m a
withSessionBracketStream sess mode cypher params project =
  Stream.bracketIO
    (sessionAcquireCursor sess mode cypher params)
    (sessionCleanupCursor (sBookmarks sess) (sTelemetrySent sess) (sessionRoutingInvalidator (sPool sess)))
    (\(_, cur, completedRef, _) ->
       Stream.append
         (project (cursorResultStream cur))
         (Stream.concatEffect (liftIO (writeIORef completedRef True) >> pure Stream.nil)))


-- ---------------------------------------------------------------------------
-- Session transaction lifecycle (pre-BEGIN retry, commit, rollback)
-- ---------------------------------------------------------------------------

sessionRoutingInvalidator :: SessionPool -> Maybe (IO ())
sessionRoutingInvalidator (DirectPool _) = Nothing
sessionRoutingInvalidator (RoutedPool rp) = Just (invalidateRoutingTable rp)

-- | Acquire a session connection and run @BEGIN@ with pre-@BEGIN@ stale-socket
-- recovery (1 immediate stale-socket retry per attempt) and @sRetry@ backoff
-- on transient\/routing errors (matching @bolty@'s @Session@).
acquireSessionTx :: HasCallStack => Session -> AccessMode -> IO CheckedOutConnection
acquireSessionTx sess mode = case sPool sess of
  DirectPool pool ->
    retryTxLoop (sRetry sess) Nothing $
      acquireBeginWithRetry (acquireConnection pool) throwIO
  RoutedPool rp ->
    -- On routed pools, acquireRoutingConnection's tryRoundRobin already
    -- invalidated rp if all candidate addresses failed, and leaves a newly
    -- refreshed table intact on concurrent per-address pool eviction
    -- (RoutingTableError). Wrapping both in PreBeginUnavailable lets
    -- retryTxLoop retry without double-invalidating the newer table.
    -- Note: bolty 0.4.0.0 exports acquireRoutingConnection without a non-CPS
    -- per-address BEGIN failover helper, so stale-socket BEGIN failures share
    -- 1 immediate retry per attempt across candidate servers before invalidating
    -- the routing table and letting retryTxLoop retry.
    retryTxLoop (sRetry sess) (Just (invalidateRoutingTable rp)) $
      acquireBeginWithRetry
        (acquireRoutedCoc rp)
        (\err -> invalidateRoutingTable rp >> throwIO (PreBeginUnavailable err))
  where
    mkBegin = do
      bms <- getBookmarks (sBookmarks sess)
      pure $ Begin (V.fromList bms) Nothing H.empty mode (sConfig sess).database Nothing

    acquireRoutedCoc rp = do
      eCoc <- P.trySync (acquireRoutingConnection rp mode)
      case eCoc of
        Right c -> pure c
        Left err
          | isConnectionError err -> throwIO (PreBeginUnavailable err)
          | Just (RoutingTableError _) <- fromException @Error err ->
              throwIO (PreBeginUnavailable err)
          | otherwise -> throwIO err

    acquireBeginWithRetry
      :: IO CheckedOutConnection
      -> (SomeException -> IO CheckedOutConnection)
      -> IO CheckedOutConnection
    acquireBeginWithRetry acquireCoc onExhausted = mask $ \restore ->
      let go canRetryBegin = do
            coc <- acquireCoc
            beginMsg <- mkBegin
            res <- P.trySync (restore (P.beginTx (cocConnection coc) beginMsg))
                     `onException` releaseConnectionOnError coc
            case res of
              Right () -> pure coc
              Left err
                | isConnectionError err -> do
                    releaseConnectionOnError coc
                    if canRetryBegin
                      then go False
                      else onExhausted err
                | otherwise -> do
                    releaseConnection coc
                    throwIO err
      in go True

-- | Acquire a session connection, begin a transaction, and open the query cursor.
sessionAcquireCursor
  :: HasCallStack
  => Session -> AccessMode -> Text -> H.HashMap Text PS.Ps
  -> IO (CheckedOutConnection, Cursor, IORef Bool, IORef Bool)
sessionAcquireCursor sess mode cypher params = mask $ \restore -> do
  coc <- acquireSessionTx sess mode
  let mOnRouteErr = sessionRoutingInvalidator (sPool sess)
  cur <- restore (openCursorWithModeDb Nothing (cocConnection coc) WriteAccess Nothing mOnRouteErr cypher params)
           `onException` rollbackOnAbortAndRelease coc
  completedRef <- newIORef False
  releasedRef  <- newIORef False
  pure (coc, cur, completedRef, releasedRef)

-- | Close the cursor (sending DISCARD if stopped early), then commit if the
-- stream ran to completion or roll back cleanly via 'P.tryRollback' otherwise
-- (avoiding secondary @queryErrorLogger@ entries on unwind). Idempotent.
sessionCleanupCursor
  :: BookmarkManager
  -> IORef Bool
  -> Maybe (IO ())
  -> (CheckedOutConnection, Cursor, IORef Bool, IORef Bool)
  -> IO ()
sessionCleanupCursor bookmarks telemetrySent mOnRouteErr (coc, cur, completedRef, releasedRef) = mask_ $ do
  alreadyReleased <- atomicModifyIORef' releasedRef (\r -> (True, r))
  unless alreadyReleased $ do
    void (closeCursor cur) `onException` releaseConnectionOnError coc
    let conn = cocConnection coc
    completed <- readIORef completedRef
    st <- P.getState conn
    if completed && st == TXready
      then commitAndRelease bookmarks telemetrySent mOnRouteErr coc
      else rollbackOnAbortAndRelease coc

commitAndRelease :: BookmarkManager -> IORef Bool -> Maybe (IO ()) -> CheckedOutConnection -> IO ()
commitAndRelease bookmarks telemetrySent mOnRouteErr coc = mask_ $ do
  let conn = cocConnection coc
  result <- try @SomeException $ do
    mbBookmark <- P.commitTx conn
    forM_ mbBookmark (updateBookmark bookmarks)
    alreadySent <- atomicModifyIORef' telemetrySent (True,)
    unless alreadySent $
      void $ P.trySync (P.sendTelemetry conn ManagedTransactions)
  case result of
    Right () -> releaseConnection coc
    Left err
      | Just (_ :: SomeAsyncException) <- fromException err -> do
          -- On async kill, skip blocking RESET/ROLLBACK round-trips;
          -- releaseConnection immediately destroys non-Ready connections.
          releaseConnection coc
          throwIO err
      | otherwise -> do
          (maybeInvalidateOnErr mOnRouteErr err >> P.tryRollback conn)
            `finally` releaseConnection coc
          throwIO err

-- | Roll back on exception\/abort\/early-stop unwind using 'P.tryRollback' so
-- cleanup never emits secondary @queryErrorLogger@ entries, matching @bolty@.
rollbackOnAbortAndRelease :: CheckedOutConnection -> IO ()
rollbackOnAbortAndRelease coc = mask_ $
  P.tryRollback (cocConnection coc) `finally` releaseConnection coc
