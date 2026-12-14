-- | Internal cursor engine and compiled stream decoders.
-- Not part of the public API.
module Database.Bolty.Streamly.Internal.Cursor
  ( ResultStream(..)
    -- * Composable compiled stream decoders
  , decodeStream
  , decodeStreamEither
  , decodeChunkStream
  , decodeChunkStreamEither
    -- * Routing invalidation helper
  , maybeInvalidateOnErr
    -- * Cursor lifecycle
  , Cursor(..)
  , validateFetchSize
  , openCursorWithModeDb
  , pullNextChunk
  , closeCursorDetailed
  , closeCursor
  , cursorResultStreamWithLift
  , withQueryStreamWithLift
  ) where

import           Control.Exception       (SomeException, fromException, mask, mask_, throwIO,
                                          toException)
import           Control.Monad           (unless, void, when)
import           Control.Monad.Catch     (MonadMask, MonadThrow)
import qualified Control.Monad.Catch     as MC
import           Data.Either             (fromRight)
import           Data.Foldable           (forM_)
import qualified Data.HashMap.Strict     as HM
import           Data.Int                (Int64)
import           Data.IORef              (IORef, newIORef, readIORef, writeIORef)
import           Data.Kind               (Type)
import           Data.Maybe              (fromMaybe)
import qualified Data.PackStream.Ps      as PS
import           Data.Text               (Text)
import qualified Data.Vector             as V
import           Data.Word               (Word64)
import           GHC.Clock               (getMonotonicTimeNSec)
import           GHC.Stack               (HasCallStack)
import           Streamly.Data.Stream    (Stream)
import qualified Streamly.Data.Stream    as Stream
import qualified Streamly.Data.Unfold    as Unfold

import           Database.Bolty.AccessMode (AccessMode)
import           Database.Bolty.Decode     (DecodeError, RowDecoder, compileRowDecoder)
import qualified Database.Bolty.Internal   as BI
import           Database.Bolty.Pool       (shouldInvalidateRouting)
import           Database.Bolty.Record     (Record)
import           Database.Bolty.Types      (Error(..), QueryMeta, ServerState(..))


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
-- Composable compiled stream decoders
-- ---------------------------------------------------------------------------

-- | Compile a t'RowDecoder' once against @cols@ and decode each record in a
-- stream, throwing t'DecodeError' on schema mismatches (such as
-- 'Database.Bolty.Decode.MissingField' or
-- 'Database.Bolty.Decode.IndexOutOfBounds', even when the stream yields zero
-- rows) or on the first malformed row.
--
-- Polymorphic in t'MonadThrow' so it composes inside both 'IO' and
-- t'Control.Monad.IO.Class.MonadIO' stacks as well as pure
-- @t'Database.Bolty.Bolty' :> es@ @effectful@ stacks (without needing @IOE@).
--
-- @
-- Stream.fold Fold.toList (decodeStream (field \"n\" int64) (rsFields rs) (rsRecords rs))
-- @
decodeStream :: MonadThrow m => RowDecoder a -> V.Vector Text -> Stream m Record -> Stream m a
decodeStream decoder cols recs = case compileRowDecoder decoder cols of
  Left err  -> Stream.concatEffect (MC.throwM err)
  Right run -> Stream.mapM (either MC.throwM pure . run) recs

-- | Compile a t'RowDecoder' once against @cols@ and decode each record in a
-- stream, pairing per-row decode failures with the offending t'Record' instead
-- of aborting the stream.
--
-- Schema-level failures (missing column names or out-of-range column indices in
-- @cols@) are returned immediately in the outer @Left@, even before consuming
-- the stream, matching 'Database.Bolty.Decode.decodeRowsEither'.
decodeStreamEither
  :: Monad m
  => RowDecoder a
  -> V.Vector Text
  -> Stream m Record
  -> Either DecodeError (Stream m (Either (Record, DecodeError) a))
decodeStreamEither decoder cols recs = do
  run <- compileRowDecoder decoder cols
  Right $ fmap (\rec -> either (\err -> Left (rec, err)) Right (run rec)) recs

-- | Compile a t'RowDecoder' once against @cols@ and decode each chunk of
-- records, throwing t'DecodeError' immediately on schema mismatches (even on
-- zero chunks) or short-circuiting the chunk on the first malformed row.
--
-- Polymorphic in t'MonadThrow' so it composes inside both 'IO' and
-- t'Control.Monad.IO.Class.MonadIO' stacks as well as pure
-- @t'Database.Bolty.Bolty' :> es@ @effectful@ stacks.
decodeChunkStream
  :: MonadThrow m
  => RowDecoder a -> V.Vector Text -> Stream m (V.Vector Record) -> Stream m (V.Vector a)
decodeChunkStream decoder cols chunks = case compileRowDecoder decoder cols of
  Left err  -> Stream.concatEffect (MC.throwM err)
  Right run -> Stream.mapM (either MC.throwM pure . V.mapM run) chunks

-- | Compile a t'RowDecoder' once against @cols@ and decode each chunk of
-- records into @V.Vector ('Either' (t'Record', t'DecodeError') a)@ so callers
-- can inspect or log malformed rows without aborting the stream.
--
-- Schema-level failures are returned immediately in the outer @Left@, matching
-- 'Database.Bolty.Decode.decodeRowsEither'.
decodeChunkStreamEither
  :: Monad m
  => RowDecoder a
  -> V.Vector Text
  -> Stream m (V.Vector Record)
  -> Either DecodeError (Stream m (V.Vector (Either (Record, DecodeError) a)))
decodeChunkStreamEither decoder cols chunks = do
  run <- compileRowDecoder decoder cols
  Right $ fmap (V.map (\rec -> either (\err -> Left (rec, err)) Right (run rec))) chunks


-- ---------------------------------------------------------------------------
-- Routing error invalidation helper
-- ---------------------------------------------------------------------------

-- | Invoke an optional routing-table invalidation hook when an exception
-- represents a stale-routing Neo4j error ('shouldInvalidateRouting').
-- Swallows synchronous hook errors so the original failure is never masked.
maybeInvalidateOnErr :: Maybe (IO ()) -> SomeException -> IO ()
maybeInvalidateOnErr Nothing _ = pure ()
maybeInvalidateOnErr (Just onInvalidate) e =
  when (maybe False shouldInvalidateRouting (fromException @Error e)) $
    void $ BI.trySync onInvalidate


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
  { curConn         :: !BI.Connection
  , curCypher       :: !Text
  , curParams       :: !(HM.HashMap Text PS.Ps)
  , curRunResp      :: !BI.SuccessRun
  , curIsExplicit   :: !Bool
  , curFetchSize    :: !Int64
  , curStartNs      :: !Word64
  , curStateRef     :: !(IORef CursorState)
  , curOnRoutingErr :: !(Maybe (IO ()))
  }

validateFetchSize :: Text -> Int64 -> IO ()
validateFetchSize label n
  | n == 0 || n < -1 = throwIO $ WrongMessageFormat (label <> " must be > 0 or -1")
  | otherwise        = pure ()

openCursorWithModeDb
  :: HasCallStack
  => Maybe Int64
  -> BI.Connection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Text
  -> HM.HashMap Text PS.Ps
  -> IO Cursor
openCursorWithModeDb mFetchSize conn accessMode mDb mOnRouteErr cypher params = do
  let fetchSz = fromMaybe conn.fetchSize mFetchSize
      fsLabel :: Text
      fsLabel = case mFetchSize of
        Just _  -> "StreamOptions soFetchSize"
        Nothing -> "Connection fetchSize"
  t0 <- getMonotonicTimeNSec
  runRes <- BI.trySync $ do
    validateFetchSize fsLabel fetchSz
    BI.requestRunStreamWithModeDbIO conn accessMode mDb cypher params
  (runResp, isExplicit) <- case runRes of
    Right v -> pure v
    Left err -> do
      t1 <- getMonotonicTimeNSec
      maybeInvalidateOnErr mOnRouteErr err
      BI.fireErrorLogger conn cypher params err (t1 - t0)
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

-- | Pull the next non-empty batch from the cursor, or 'Nothing' when exhausted.
-- Masked around wire completion and @curStateRef@ updates so an async exception
-- arriving right after the final batch cannot leave @curStateRef@ open and
-- trigger a spurious @DISCARD@ on an already-closed server cursor.
-- Wire I\/O inside 'BI.requestPullBatchIO' remains interruptible under
-- @MaskedInterruptible@.
pullNextChunk :: HasCallStack => Cursor -> IO (Maybe (V.Vector Record))
pullNextChunk Cursor{curConn, curCypher, curParams, curRunResp, curIsExplicit, curFetchSize, curStartNs, curStateRef, curOnRoutingErr} =
  mask $ \restore ->
    let go = do
          st <- readIORef curStateRef
          if csClosed st || not (csHasMore st)
            then pure Nothing
            else do
              pullRes <- BI.trySync $
                BI.requestPullBatchIO curConn curFetchSize (BI.successQid curRunResp) curIsExplicit
              (recs, hasMore, mMeta) <- case pullRes of
                Right v -> pure v
                Left err -> do
                  t1 <- getMonotonicTimeNSec
                  writeIORef curStateRef $! st { csHasMore = False, csError = Just err, csClosed = True }
                  maybeInvalidateOnErr curOnRoutingErr err
                  restore $ BI.fireErrorLogger curConn curCypher curParams err (t1 - curStartNs)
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
                      BI.fireStreamLogger curConn curCypher curParams curRunResp pulled' meta (t1 - curStartNs)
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
      connSt <- BI.getState curConn
      let canDiscard = if curIsExplicit
            then connSt == TXready
            else connSt == Streaming
          finishErr :: SomeException -> IO () -> IO (Either SomeException (Maybe QueryMeta))
          finishErr err onState = do
            t1 <- getMonotonicTimeNSec
            writeIORef curStateRef $! st { csHasMore = False, csError = Just err, csClosed = True }
            onState
            when logErrors $
              BI.fireErrorLogger curConn curCypher curParams err (t1 - curStartNs)
            pure (Left err)
      if canDiscard
        then do
          res <- BI.trySync $ BI.requestDiscardIO curConn (BI.successQid curRunResp) curIsExplicit
          case res of
            Right meta -> do
              t1 <- getMonotonicTimeNSec
              writeIORef curStateRef $! st
                { csHasMore = False
                , csMeta    = Just meta
                , csClosed  = True
                }
              BI.fireStreamLogger curConn curCypher curParams curRunResp (csPulled st) meta (t1 - curStartNs)
              pure (Right (Just meta))
            Left err ->
              finishErr err $ do
                stAfter <- BI.getState curConn
                unless curIsExplicit $
                  when (stAfter == Streaming) $ BI.setState curConn Defunct
                maybeInvalidateOnErr curOnRoutingErr err
        else
          finishErr (toException (InvalidState connSt "DISCARD")) $
            when (curIsExplicit && connSt == TXstreaming) $
              BI.setState curConn Defunct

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
       { rsFields  = BI.successFields (curRunResp cur)
       , rsChunks  = chunks
       , rsRecords = recs
       }

-- | Bracketed query streaming parameterized by an @IO -> m@ lifting function
-- (@liftIO@ for t'Control.Monad.IO.Class.MonadIO' callers, @unsafeEff_@ for
-- pure @Bolty :> es@).
-- Uses @generalBracket@ so both exceptions and monadic aborts
-- (@ExceptT@\/@MaybeT@) deterministically discard the server cursor, while
-- propagating real @DISCARD@ failures on normal callback completion instead
-- of masking them with 'WrongMessageFormat'.
withQueryStreamWithLift
  :: (HasCallStack, MonadMask m)
  => (forall x. IO x -> m x)
  -> Maybe Int64
  -> BI.Connection
  -> AccessMode
  -> Maybe Text
  -> Maybe (IO ())
  -> Text
  -> HM.HashMap Text PS.Ps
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
