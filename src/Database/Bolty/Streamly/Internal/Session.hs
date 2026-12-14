-- | Internal pool, routing, and session bracketed streaming helpers.
-- Not part of the public API.
module Database.Bolty.Streamly.Internal.Session
  ( withPoolStreamFetch
  , withRoutingStreamFetch
  , withSessionStreamConfigFetch
  , withSessionStreamOutcomeFetch
  ) where

import           Control.Exception                       (SomeAsyncException, SomeException, catch,
                                                          finally, fromException, mask, mask_,
                                                          onException, throwIO, try)
import           Control.Monad                           (unless, void)
import           Control.Monad.Catch                     (MonadMask)
import qualified Control.Monad.Catch                     as MC
import           Control.Monad.IO.Class                  (MonadIO, liftIO)
import           Data.Foldable                           (forM_)
import qualified Data.HashMap.Strict                     as HM
import           Data.Int                                (Int64)
import           Data.IORef                              (IORef, atomicModifyIORef')
import qualified Data.PackStream.Ps                      as PS
import           Data.Text                               (Text)
import qualified Data.Vector                             as V
import           GHC.Stack                               (HasCallStack, withFrozenCallStack)

import           Database.Bolty                          (sendTelemetry)
import           Database.Bolty.AccessMode               (AccessMode(..))
import qualified Database.Bolty.Internal                 as BI
import           Database.Bolty.Pool                     (BoltPool, CheckedOutConnection,
                                                          PreBeginUnavailable(..),
                                                          acquireConnection, cocConnection,
                                                          isConnectionError, releaseConnection,
                                                          releaseConnectionOnError, retryTxLoop,
                                                          shouldInvalidateRouting)
import           Database.Bolty.Routing                  (RoutingPool, acquireRoutingConnection,
                                                          invalidateRoutingTable, rpRoutingDb)
import           Database.Bolty.Session                  (BookmarkManager, Session,
                                                          SessionConfig(..), SessionPool(..),
                                                          getBookmarks, sBookmarks, sConfig,
                                                          sPool, sRetry, sTelemetrySent,
                                                          updateBookmark)
import           Database.Bolty.Streamly.Internal.Cursor
import           Database.Bolty.Types                    (Error(..), QueryMeta, ServerState(..),
                                                          TelemetryApi(..), TxConfig(..),
                                                          TxDecision(..), TxOutcome(..))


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
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withCheckedOutStreamFetch acquireCoc mode mDb mOnRouteErr mFetchSize cypher params action = do
  liftIO $ forM_ mFetchSize (validateFetchSize "StreamOptions soFetchSize")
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
  -> HM.HashMap Text PS.Ps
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
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withRoutingStreamFetch mFetchSize rp mode =
  withCheckedOutStreamFetch
    (acquireRoutingConnection rp mode)
    mode
    (rpRoutingDb rp)
    (Just (invalidateRoutingTable rp))
    mFetchSize

withSessionStreamConfigFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => Maybe Int64
  -> Session
  -> TxConfig
  -> Text
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m a)
  -> m (a, QueryMeta)
withSessionStreamConfigFetch mFetchSize sess txCfg cypher params action = do
  liftIO $ forM_ mFetchSize (validateFetchSize "StreamOptions soFetchSize")
  fst <$> MC.generalBracket
    (liftIO $ acquireSessionTx sess txCfg)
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

withSessionStreamOutcomeFetch
  :: (HasCallStack, MonadIO m, MonadMask m)
  => Maybe Int64
  -> Session
  -> TxConfig
  -> Text
  -> HM.HashMap Text PS.Ps
  -> (ResultStream m -> m (a, TxDecision))
  -> m (TxOutcome (a, QueryMeta))
withSessionStreamOutcomeFetch mFetchSize sess txCfg cypher params action = do
  liftIO $ forM_ mFetchSize (validateFetchSize "StreamOptions soFetchSize")
  (_, mOutcome) <- MC.generalBracket
    (liftIO $ acquireSessionTxOnce sess txCfg)
    (\coc exitCase -> case exitCase of
      MC.ExitCaseSuccess ((val, decision), meta) ->
        liftIO $ Just <$> finishSessionOutcome
          (sBookmarks sess) (sTelemetrySent sess) (sessionRoutingInvalidator (sPool sess))
          coc (val, meta) decision
      MC.ExitCaseException _ ->
        liftIO (rollbackOnAbortAndRelease coc) >> pure Nothing
      MC.ExitCaseAbort ->
        liftIO (rollbackOnAbortAndRelease coc) >> pure Nothing)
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
  case mOutcome of
    Just outcome -> pure outcome
    Nothing      -> MC.throwM $ WrongMessageFormat "withSessionStreamOutcome: missing transaction outcome"


-- ---------------------------------------------------------------------------
-- Session transaction lifecycle (DB validation, pre-BEGIN retry, commit/outcome)
-- ---------------------------------------------------------------------------

sessionRoutingInvalidator :: SessionPool -> Maybe (IO ())
sessionRoutingInvalidator (DirectPool _)  = Nothing
sessionRoutingInvalidator (RoutedPool rp) = Just (invalidateRoutingTable rp)

resolveSessionDb :: HasCallStack => Session -> Maybe Text -> IO (Maybe Text)
resolveSessionDb sess mTxDb = withFrozenCallStack $
  case (mTxDb, (sConfig sess).database) of
    (Nothing, sDb) -> pure sDb
    (Just tDb, Just sDb)
      | tDb == sDb -> pure (Just tDb)
      | otherwise  -> throwIO $ WrongMessageFormat $
          "TxConfig txDatabase (" <> tDb <> ") does not match Session database (" <> sDb <> ")"
    (Just tDb, Nothing) -> case sPool sess of
      DirectPool _ -> pure (Just tDb)
      RoutedPool _ -> throwIO $ WrongMessageFormat $
        "TxConfig txDatabase (" <> tDb <> ") does not match RoutingPool routingDb (Nothing / default database)"

mergeSessionBookmarks :: BookmarkManager -> V.Vector Text -> IO (V.Vector Text)
mergeSessionBookmarks bmMgr extraBms = do
  sessionBms <- getBookmarks bmMgr
  let base = V.fromList sessionBms
  pure $ if V.null extraBms then base else base <> extraBms

mkSessionBegin :: BookmarkManager -> TxConfig -> Maybe Text -> IO BI.Begin
mkSessionBegin bmMgr txCfg effectiveDb = do
  bms <- mergeSessionBookmarks bmMgr (txBookmarks txCfg)
  pure $ BI.txConfigToBegin txCfg { txDatabase = effectiveDb, txBookmarks = bms }

acquireRoutedCoc :: HasCallStack => RoutingPool -> AccessMode -> IO CheckedOutConnection
acquireRoutedCoc rp mode = do
  eCoc <- BI.trySync (acquireRoutingConnection rp mode)
  case eCoc of
    Right c -> pure c
    Left err
      | isConnectionError err -> throwIO (PreBeginUnavailable err)
      | Just (RoutingTableError _) <- fromException @Error err ->
          throwIO (PreBeginUnavailable err)
      | otherwise -> throwIO err

acquireBeginWithRetry
  :: HasCallStack
  => IO CheckedOutConnection
  -> IO BI.Begin
  -> (SomeException -> IO CheckedOutConnection)
  -> (SomeException -> IO CheckedOutConnection)
  -> IO CheckedOutConnection
acquireBeginWithRetry acquireCoc mkBegin onConnExhausted onRoutingErr = mask $ \restore ->
  let go canRetryBegin = do
        beginMsg <- mkBegin
        coc <- acquireCoc
        res <- BI.trySync (restore (BI.beginTx (cocConnection coc) beginMsg))
                 `onException` releaseConnectionOnError coc
        case res of
          Right () -> pure coc
          Left err
            | isConnectionError err -> do
                releaseConnectionOnError coc
                if canRetryBegin
                  then go False
                  else onConnExhausted err
            | maybe False shouldInvalidateRouting (fromException @Error err) -> do
                releaseConnection coc
                onRoutingErr err
            | otherwise -> do
                releaseConnection coc
                throwIO err
  in go True

-- | Acquire a session connection and run @BEGIN@ with pre-@BEGIN@ stale-socket
-- recovery (1 immediate stale-socket retry per attempt) and @sRetry@ backoff
-- on transient\/routing errors (matching @bolty@'s @withSessionTxConfig@).
acquireSessionTx :: HasCallStack => Session -> TxConfig -> IO CheckedOutConnection
acquireSessionTx sess txCfg = do
  effectiveDb <- resolveSessionDb sess (txDatabase txCfg)
  let mkBegin = mkSessionBegin (sBookmarks sess) txCfg effectiveDb
      mode    = txMode txCfg
  case sPool sess of
    DirectPool pool ->
      retryTxLoop (sRetry sess) Nothing $
        acquireBeginWithRetry (acquireConnection pool) mkBegin throwIO throwIO
    RoutedPool rp ->
      retryTxLoop (sRetry sess) (Just (invalidateRoutingTable rp)) $
        acquireBeginWithRetry
          (acquireRoutedCoc rp mode)
          mkBegin
          (\err -> invalidateRoutingTable rp >> throwIO (PreBeginUnavailable err))
          throwIO

-- | Single-attempt pre-@BEGIN@ acquisition for 'withSessionStreamOutcomeFetch'
-- (matching @bolty@'s @withSessionTxOutcome@). On a routed session, refreshes
-- the routing table and retries once if all cached servers fail, a per-address
-- pool is evicted, or a demoted server rejects @BEGIN@ with a routing error.
acquireSessionTxOnce :: HasCallStack => Session -> TxConfig -> IO CheckedOutConnection
acquireSessionTxOnce sess txCfg = do
  effectiveDb <- resolveSessionDb sess (txDatabase txCfg)
  let mkBegin = mkSessionBegin (sBookmarks sess) txCfg effectiveDb
      mode    = txMode txCfg
  case sPool sess of
    DirectPool pool ->
      acquireBeginWithRetry (acquireConnection pool) mkBegin throwIO throwIO
        `catch` \(PreBeginUnavailable orig) -> throwIO orig
    RoutedPool rp ->
      let runOnce =
            acquireBeginWithRetry
              (acquireRoutedCoc rp mode)
              mkBegin
              (\err -> invalidateRoutingTable rp >> throwIO (PreBeginUnavailable err))
              (\err -> invalidateRoutingTable rp >> throwIO (PreBeginUnavailable err))
      in runOnce `catch` \(PreBeginUnavailable _) ->
           runOnce `catch` \(PreBeginUnavailable orig) -> throwIO orig

sendSessionTelemetryOnce :: IORef Bool -> BI.Connection -> IO ()
sendSessionTelemetryOnce sentRef conn = do
  alreadySent <- atomicModifyIORef' sentRef (True,)
  unless alreadySent $
    void $ BI.trySync (sendTelemetry conn ManagedTransactions)

commitAndRelease :: BookmarkManager -> IORef Bool -> Maybe (IO ()) -> CheckedOutConnection -> IO ()
commitAndRelease bookmarks telemetrySent mOnRouteErr coc = mask_ $ do
  let conn = cocConnection coc
  result <- try @SomeException $ do
    mbBookmark <- BI.commitTx conn
    forM_ mbBookmark (updateBookmark bookmarks)
    sendSessionTelemetryOnce telemetrySent conn
  case result of
    Right () -> releaseConnection coc
    Left err
      | Just (_ :: SomeAsyncException) <- fromException err -> do
          -- On async kill, skip blocking RESET/ROLLBACK round-trips;
          -- releaseConnection immediately destroys non-Ready connections.
          releaseConnection coc
          throwIO err
      | otherwise -> do
          (maybeInvalidateOnErr mOnRouteErr err >> BI.tryRollback conn)
            `finally` releaseConnection coc
          throwIO err

finishSessionOutcome
  :: BookmarkManager
  -> IORef Bool
  -> Maybe (IO ())
  -> CheckedOutConnection
  -> a
  -> TxDecision
  -> IO (TxOutcome a)
finishSessionOutcome _ _ _ coc val RollbackTx = mask_ $ do
  rollbackOnAbortAndRelease coc
  pure (TxRolledBack val)
finishSessionOutcome bookmarks telemetrySent mOnRouteErr coc val CommitTx = mask_ $ do
  let conn = cocConnection coc
  commitRes <- BI.trySync (BI.commitTx conn) `onException` releaseConnection coc
  case commitRes of
    Right mBm -> do
      (forM_ mBm (updateBookmark bookmarks) >> sendSessionTelemetryOnce telemetrySent conn)
        `finally` releaseConnection coc
      pure (TxCommitted val mBm)
    Left err -> case fromException @Error err of
      Just (ResponseErrorFailure _ _) -> do
        maybeInvalidateOnErr mOnRouteErr err `finally` releaseConnection coc
        throwIO err
      Just ResponseErrorIgnored -> do
        maybeInvalidateOnErr mOnRouteErr err `finally` releaseConnection coc
        throwIO err
      Just (InvalidState _ _) -> do
        (maybeInvalidateOnErr mOnRouteErr err >> BI.tryRollback conn)
          `finally` releaseConnection coc
        throwIO err
      _ -> do
        (maybeInvalidateOnErr mOnRouteErr err >> BI.setState conn Defunct)
          `finally` releaseConnection coc
        pure (TxCommitUnconfirmed val err)

-- | Roll back on exception\/abort\/explicit-rollback unwind using
-- 'BI.tryRollback' so cleanup never emits secondary @queryErrorLogger@ entries,
-- matching @bolty@.
rollbackOnAbortAndRelease :: CheckedOutConnection -> IO ()
rollbackOnAbortAndRelease coc = mask_ $
  BI.tryRollback (cocConnection coc) `finally` releaseConnection coc
