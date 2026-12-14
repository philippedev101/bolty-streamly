module Main (main) where

import           Test.Sandwich                  hiding (Failure, (:>))

import           Control.Exception              (IOException, SomeException, bracket, try)
import           Control.Monad.Except           (runExceptT, throwError)
import           Control.Monad.IO.Class         (liftIO)
import           Data.Functor.Identity          (Identity(runIdentity))
import qualified Data.HashMap.Strict            as HM
import           Data.Int                       (Int64)
import           Data.IORef                     (atomicModifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.PackStream.Ps             as PS
import qualified Data.Text                      as T
import qualified Data.Vector                    as V
import           Effectful                      (Eff, runEff, (:>))
import qualified Effectful.Error.Static         as EError
import qualified Effectful.State.Static.Local   as EState
import qualified Streamly.Data.Fold             as Fold
import qualified Streamly.Data.Stream           as Stream

import           Database.Bolty                 (AccessMode(..), Bolt(..), Bolty, DecodeError(..),
                                                 Error(..), Notification(..), PoolConfig(..),
                                                 PoolCounters(..), QueryErrorLog(..), QueryLog(..),
                                                 QueryMeta, RoutingPoolConfig(..), ServerState(..),
                                                 ValidationStrategy(..), close, column, connect,
                                                 createPool, createRoutingPool, createSession,
                                                 defaultPoolConfig, defaultRoutingPoolConfig,
                                                 defaultSessionConfig, destroyPool,
                                                 destroyRoutingPool, field, int64, poolCounters,
                                                 queryOneWith, runBolty, withBoltTransaction)
import qualified Database.Bolty.Internal        as BI
import           Database.Bolty.Streamly

import           Test.Streamly.MockServer       (MockReply(..), mkLoopbackConfig,
                                                 mkRoutingTableResp, withMockBoltServer,
                                                 withMockBoltServerCustom)
import           Test.Streamly.RoutingSessionSpec (routingAndSessionWireTests)


spec :: TopSpec
spec = do
  pureDecodeTests
  cursorAndBracketWireTests
  writeBatchesTests
  routingAndSessionWireTests


pureDecodeTests :: TopSpec
pureDecodeTests = describe "Compiled stream decoders" $ do
  it "decodeStreamEither and decodeChunkStreamEither catch schema errors immediately (even on 0 rows) and pair bad rows with Record" $ liftIO $ do
    let cols = V.fromList ["n"]
        badRow = V.fromList [BoltString "bad"]
        rows = [ V.fromList [BoltInteger 1]
               , badRow
               , V.fromList [BoltInteger 3]
               ]
    -- Schema errors fail immediately in outer Left, even on an empty stream
    case decodeStreamEither (field "missing" int64) cols (Stream.nil :: Stream IO (V.Vector Bolt)) of
      Left (MissingField "missing") -> pure ()
      Left other -> expectationFailure ("Expected MissingField, got: " <> show other)
      Right _    -> expectationFailure "Expected Left MissingField on 0-row decodeStreamEither"
    case decodeStreamEither (column 5 int64) cols (Stream.nil :: Stream IO (V.Vector Bolt)) of
      Left (IndexOutOfBounds 5 1) -> pure ()
      Left other -> expectationFailure ("Expected IndexOutOfBounds, got: " <> show other)
      Right _    -> expectationFailure "Expected Left IndexOutOfBounds on 0-row decodeStreamEither"
    case decodeChunkStreamEither (field "missing" int64) cols (Stream.nil :: Stream IO (V.Vector (V.Vector Bolt))) of
      Left (MissingField "missing") -> pure ()
      Left other -> expectationFailure ("Expected MissingField, got: " <> show other)
      Right _    -> expectationFailure "Expected Left MissingField on 0-chunk decodeChunkStreamEither"

    -- Per-row errors preserve the offending Record alongside DecodeError
    case decodeStreamEither (field "n" int64) cols (Stream.fromList rows) of
      Left err -> expectationFailure ("Unexpected schema error: " <> show err)
      Right s  -> do
        res <- Stream.fold Fold.toList s
        case res of
          [Right 1, Left (rec, TypeMismatch _ _), Right 3] -> rec `shouldBe` badRow
          other -> expectationFailure ("Unexpected decodeStreamEither result: " <> show other)

    let badChunkRow = V.fromList [BoltString "oops"]
        chunks = [ V.fromList [V.fromList [BoltInteger 10], badChunkRow]
                 , V.fromList [V.fromList [BoltInteger 20]]
                 ]
    case decodeChunkStreamEither (field "n" int64) cols (Stream.fromList chunks) of
      Left err -> expectationFailure ("Unexpected schema error: " <> show err)
      Right s  -> do
        cRes <- Stream.fold Fold.toList s
        case cRes of
          [v1, v2] -> do
            case V.toList v1 of
              [Right 10, Left (rec, TypeMismatch _ _)] -> rec `shouldBe` badChunkRow
              other -> expectationFailure (show other)
            v2 `shouldBe` V.singleton (Right 20)
          other -> expectationFailure (show other)

    -- Works in a pure non-IO, non-MonadThrow monad (Identity)
    case decodeStreamEither (field "n" int64) cols (Stream.fromList [V.singleton (BoltInteger 7)] :: Stream Identity (V.Vector Bolt)) of
      Right s -> runIdentity (Stream.fold Fold.toList s) `shouldBe` [Right 7]
      Left e  -> expectationFailure ("Unexpected Identity decodeStreamEither error: " <> show e)
    case decodeChunkStreamEither (field "n" int64) cols (Stream.fromList [V.singleton (V.singleton (BoltInteger 8))] :: Stream Identity (V.Vector (V.Vector Bolt))) of
      Right s -> runIdentity (Stream.fold Fold.toList s) `shouldBe` [V.singleton (Right 8)]
      Left e  -> expectationFailure ("Unexpected Identity decodeChunkStreamEither error: " <> show e)

  it "decodeStream and decodeChunkStream fail fast on 0-row schema errors and throw TypeMismatch on malformed rows" $ liftIO $ do
    let cols = V.fromList ["n"]
        good = [V.fromList [BoltInteger 1], V.fromList [BoltInteger 2]]
        bad  = [V.fromList [BoltInteger 1], V.fromList [BoltString "nope"]]
    -- Fail fast on 0-row/0-chunk schema mismatch
    try @DecodeError (Stream.fold Fold.toList (decodeStream (field "typo" int64) cols Stream.nil)) >>= \case
      Left (MissingField "typo") -> pure ()
      other -> expectationFailure ("Expected MissingField on 0-row decodeStream, got: " <> show other)
    try @DecodeError (Stream.fold Fold.toList (decodeStream (column 2 int64) cols Stream.nil)) >>= \case
      Left (IndexOutOfBounds 2 1) -> pure ()
      other -> expectationFailure ("Expected IndexOutOfBounds on 0-row decodeStream, got: " <> show other)
    try @DecodeError (Stream.fold Fold.toList (decodeChunkStream (field "typo" int64) cols Stream.nil)) >>= \case
      Left (MissingField "typo") -> pure ()
      other -> expectationFailure ("Expected MissingField on 0-chunk decodeChunkStream, got: " <> show other)

    -- Happy path and per-row TypeMismatch
    Stream.fold Fold.toList (decodeStream (field "n" int64) cols (Stream.fromList good)) >>= (`shouldBe` [1, 2])
    Stream.fold Fold.toList (decodeChunkStream (field "n" int64) cols (Stream.fromList [V.fromList good]))
      >>= (`shouldBe` [V.fromList [1, 2]])
    try @DecodeError (Stream.fold Fold.toList (decodeStream (field "n" int64) cols (Stream.fromList bad))) >>= \case
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure ("Expected TypeMismatch from decodeStream, got: " <> show other)
    try @DecodeError (Stream.fold Fold.toList (decodeChunkStream (field "n" int64) cols (Stream.fromList [V.fromList bad]))) >>= \case
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure ("Expected TypeMismatch from decodeChunkStream, got: " <> show other)


cursorAndBracketWireTests :: TopSpec
cursorAndBracketWireTests = describe "Cursor engine, DISCARD, queryErrorLogger, Bolty :> es & ExitCaseAbort (mock TCP)" $ do
  it "streams multi-batch PULL, empty results, soFetchSize=-1, unconsumed DISCARD, tolerant decodeStreamEither, and error logging" $ liftIO $ do
    modeRef     <- newIORef ("multi" :: String)
    batchRef    <- newIORef (0 :: Int)
    discardsRef <- newIORef (0 :: Int)
    qLogsRef    <- newIORef ([] :: [QueryLog])
    eLogsRef    <- newIORef ([] :: [QueryErrorLog])
    notifsRef   <- newIORef ([] :: [Notification])
    let notifPs = PS.PsDictionary $ HM.fromList
          [ ("code", PS.PsString "Neo.ClientNotification.Test")
          , ("title", PS.PsString "Notice")
          , ("description", PS.PsString "desc")
          , ("severity", PS.PsString "INFORMATION")
          ]
        handler (0x10, _) = do
          m <- readIORef modeRef
          writeIORef batchRef 0
          case m of
            "run-fail" -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.SyntaxError" "bad cypher")]
            _          -> pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, _) = do
          m <- readIORef modeRef
          b <- atomicModifyIORef' batchRef (\c -> (c + 1, c + 1))
          case (m, b) of
            ("empty", _)     -> pure $ MockSend [BI.RSuccess HM.empty]
            ("either", _)    -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1)), BI.RRecord (V.singleton (BoltString "bad")), BI.RSuccess HM.empty]
            ("pull-fail", 1) -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
            ("pull-fail", _) -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.ArithmeticError" "/ by zero")]
            ("multi", 1)     -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 10)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
            ("multi", 2)     -> pure $ MockSend [BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
            ("multi", _)     -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 20)), BI.RSuccess (HM.singleton "notifications" (PS.PsList (V.singleton notifPs)))]
            _                -> pure $ MockSend [BI.RSuccess HM.empty]
        handler (0x2F, _) = atomicModifyIORef' discardsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler _ = pure $ MockSend [BI.RSuccess HM.empty]

    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000
              (Just (\ql _ -> atomicModifyIORef' qLogsRef (\xs -> (xs <> [ql], ()))))
              (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ()))))
              (Just (\n -> atomicModifyIORef' notifsRef (\xs -> (xs <> [n], ()))))
      bracket (connect vc) close $ \conn -> do
        -- 1. Multi-batch stream with empty intermediate batch
        (vals, _meta) <- withQueryStream (StreamOptions (Just 1)) conn "MATCH (n) RETURN n" mempty $ \rs ->
          Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
        vals `shouldBe` [10, 20]
        readIORef qLogsRef >>= \case
          [ql] -> qlRowCount ql `shouldBe` 2
          other -> expectationFailure ("Expected 1 QueryLog, got: " <> show (length other))
        readIORef notifsRef >>= (\ns -> length ns `shouldBe` 1)

        -- 2. Zero-row / empty result set + soFetchSize = Just (-1)
        writeIORef modeRef "empty"
        writeIORef qLogsRef []
        (emptyRows, _) <- withQueryStream (StreamOptions (Just (-1))) conn "RETURN 1 WHERE false" mempty $ \rs ->
          Stream.fold Fold.toList (rsRecords rs)
        length emptyRows `shouldBe` 0
        readIORef qLogsRef >>= \case
          [ql] -> qlRowCount ql `shouldBe` 0
          other -> expectationFailure ("Expected 1 QueryLog for empty result, got: " <> show (length other))

        -- 2b. Zero-row result with bad column name throws MissingField and discards cleanly
        try @DecodeError (withQueryStream defaultStreamOptions conn "RETURN 1 WHERE false" mempty (\rs ->
          Stream.fold Fold.toList (decodeStream (field "typo" int64) (rsFields rs) (rsRecords rs)))) >>= \case
            Left (MissingField "typo") -> pure ()
            other -> expectationFailure ("Expected MissingField on 0-row withQueryStream, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Ready)

        -- 3. Unconsumed stream normal exit sends DISCARD and leaves conn Ready; escaped/re-folded stream yields empty without extra PULLs
        writeIORef modeRef "multi"
        writeIORef discardsRef 0
        (escapedRs, _) <- withQueryStream defaultStreamOptions conn "RETURN 1" mempty $ \rs -> do
          firstPass <- Stream.fold Fold.toList (rsRecords rs)
          length firstPass `shouldBe` 2
          secondPass <- Stream.fold Fold.toList (rsRecords rs)
          length secondPass `shouldBe` 0
          pure rs
        afterExit <- Stream.fold Fold.toList (rsRecords escapedRs)
        length afterExit `shouldBe` 0
        ((), _) <- withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\_ -> pure ())
        readIORef discardsRef >>= (`shouldBe` 1)
        BI.getState conn >>= (`shouldBe` Ready)

        -- 4. Tolerant decodeStreamEither inside withQueryStream yields Right/Left (Record, DecodeError)
        writeIORef modeRef "either"
        (eitherRes, _) <- withQueryStream defaultStreamOptions conn "UNWIND [1, 'bad'] AS n RETURN n" mempty $ \rs ->
          case decodeStreamEither (field "n" int64) (rsFields rs) (rsRecords rs) of
            Left err -> fail (show err)
            Right s  -> Stream.fold Fold.toList s
        case eitherRes of
          [Right 1, Left (rec, TypeMismatch _ _)] -> rec `shouldBe` V.singleton (BoltString "bad")
          other -> expectationFailure ("Unexpected decodeStreamEither: " <> show other)
        BI.getState conn >>= (`shouldBe` Ready)

        -- 5. Invalid soFetchSize & invalid conn.fetchSize fire queryErrorLogger and throw WrongMessageFormat
        writeIORef eLogsRef []
        try @Error (withQueryStream (StreamOptions (Just 0)) conn "RETURN 1" mempty (\_ -> pure ())) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)
        try @Error (withQueryStream defaultStreamOptions (conn { BI.fetchSize = 0 }) "RETURN 1" mempty (\_ -> pure ())) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 2)

        -- 6. RUN failure fires queryErrorLogger and recovers auto-commit conn to Ready
        writeIORef modeRef "run-fail"
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "BAD" mempty (\_ -> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["BAD"])
        BI.getState conn >>= (`shouldBe` Ready)

        -- 7. Mid-PULL failure fires queryErrorLogger and recovers auto-commit conn to Ready
        writeIORef modeRef "pull-fail"
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "DIV0" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["DIV0"])
        BI.getState conn >>= (`shouldBe` Ready)

  it "propagates real DISCARD failure (auto-commit -> Ready, explicit TX -> Failed, TCP drop -> Defunct), suppresses unwind logs, isolates logger" $ liftIO $ do
    discardModeRef <- newIORef ("failure" :: String)
    resetsRef      <- newIORef (0 :: Int)
    eLogsRef       <- newIORef ([] :: [QueryErrorLog])
    notifsRef      <- newIORef ([] :: [Notification])
    let notifPs = PS.PsList $ V.singleton $ PS.PsDictionary $ HM.fromList
          [ ("code", PS.PsString "Neo.ClientNotification.Statement.CartesianProduct")
          , ("title", PS.PsString "Cartesian product")
          , ("description", PS.PsString "Cartesian product")
          , ("severity", PS.PsString "WARNING")
          ]
        handler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler (0x10, _) = pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, _) = pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
        handler (0x2F, _) = readIORef discardModeRef >>= \case
          "failure" -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.TransientError.Transaction.DeadlockDetected" "discard deadlock")]
          "close"   -> pure MockClose
          _         -> pure $ MockSend [BI.RSuccess (HM.singleton "notifications" notifPs)]
        handler _ = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      -- 1. Auto-commit RFailure on DISCARD: real error propagates, resets to Ready, logged once
      bracket (connect vc) close $ \conn -> do
        try @Error (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
            other -> expectationFailure ("Expected DeadlockDetected from DISCARD, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Ready)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 1)

      -- 2. Explicit-TX RFailure on DISCARD: real error propagates, stays Failed without RESET
      writeIORef eLogsRef []
      writeIORef resetsRef 0
      bracket (connect vc) close $ \conn -> do
        BI.setState conn TXready
        try @Error (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
            other -> expectationFailure ("Expected DeadlockDetected in TX DISCARD, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Failed)
        readIORef resetsRef >>= (`shouldBe` 0)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 1)

      -- 3. Auto-commit TCP drop on DISCARD: real IOException propagates, connection marked Defunct
      writeIORef eLogsRef []
      writeIORef discardModeRef "close"
      bracket (connect vc) close $ \conn -> do
        try @IOException (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left _ -> pure ()
            Right _ -> expectationFailure "Expected IOException from TCP drop on DISCARD"
        BI.getState conn >>= (`shouldBe` Defunct)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 1)

      -- 4. Callback throws primary error while DISCARD also fails: primary error preserved, NO secondary error log
      writeIORef eLogsRef []
      writeIORef discardModeRef "failure"
      bracket (connect vc) close $ \conn -> do
        try @SomeException (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\_ ->
          liftIO (fail "primary callback failure"))) >>= \case
            Left e -> T.isInfixOf "primary callback failure" (T.pack (show e)) `shouldBe` True
            Right _ -> expectationFailure "Expected primary callback failure"
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 0)

      -- 5. Throwing queryLogger must NOT skip notificationHandler
      writeIORef discardModeRef "ok"
      vcThrowLog <- mkLoopbackConfig port 2000
        (Just (\_ _ -> fail "boom logger"))
        Nothing
        (Just (\n -> atomicModifyIORef' notifsRef (\xs -> (xs <> [n], ()))))
      bracket (connect vcThrowLog) close $ \conn -> do
        (xs, _) <- withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))
        length xs `shouldBe` 1
        readIORef notifsRef >>= (\ns -> map nCode ns `shouldBe` ["Neo.ClientNotification.Statement.CartesianProduct"])

  it "withBoltStream works inside pure (Bolty :> es), streams chunks, interleaves via qid, preserves explicit-TX Failed, and discards on DecodeError" $ liftIO $ do
    pullQidsRef   <- newIORef ([] :: [Maybe PS.Ps])
    discardQidRef <- newIORef (Nothing :: Maybe PS.Ps)
    runCountRef   <- newIORef (0 :: Int)
    outerBatchRef <- newIORef (0 :: Int)
    chunkBatchRef <- newIORef (0 :: Int)
    resetsRef     <- newIORef (0 :: Int)
    lastRunRef    <- newIORef ("" :: T.Text)
    eLogsRef      <- newIORef ([] :: [QueryErrorLog])
    let handler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler (0x10, fs) = do
          let cypher = case fs V.!? 0 of { Just (PS.PsString t) -> t; _ -> "" }
          writeIORef lastRunRef cypher
          case cypher of
            "FAIL_RUN_TX" ->
              pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.SyntaxError" "bad tx run")]
            "FAIL_INNER" ->
              pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.SyntaxError" "bad inner")]
            "FAIL_PULL_TX" ->
              pure $ MockSend [BI.RSuccess (HM.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 99)])]
            "CHUNKS" -> do
              writeIORef chunkBatchRef 0
              pure $ MockSend [BI.RSuccess (HM.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 20)])]
            "OUTER" ->
              pure $ MockSend [BI.RSuccess (HM.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 10)])]
            "INNER" -> do
              n <- atomicModifyIORef' runCountRef (\c -> (c + 1, c + 1))
              pure $ MockSend [BI.RSuccess (HM.fromList [("fields", PS.PsList (V.singleton (PS.PsString "m"))), ("qid", PS.PsInteger (10 + fromIntegral n))])]
            _ ->
              pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, fs) = do
          let qidVal = case fs V.!? 0 of
                Just (PS.PsDictionary m) -> HM.lookup "qid" m
                _                        -> Nothing
          atomicModifyIORef' pullQidsRef (\xs -> (xs <> [qidVal], ()))
          curN <- readIORef runCountRef
          lastRun <- readIORef lastRunRef
          case qidVal of
            _ | lastRun == "FAIL_INNER" ->
              pure $ MockSend [BI.RIgnored]
            Just (PS.PsInteger 10) -> do
              b <- atomicModifyIORef' outerBatchRef (\c -> (c + 1, c + 1))
              let val = if b == 1 then 7 else 8
              pure $ MockSend [BI.RRecord (V.singleton (BoltInteger val)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
            Just (PS.PsInteger 20) -> do
              b <- atomicModifyIORef' chunkBatchRef (\c -> (c + 1, c + 1))
              if b == 1
                then pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1)), BI.RRecord (V.singleton (BoltInteger 2)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
                else pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 3)), BI.RSuccess HM.empty]
            Just (PS.PsInteger 99) ->
              pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.ArithmeticError" "tx pull fail")]
            _ | curN == 1 ->
              pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 70)), BI.RSuccess HM.empty]
            _ | curN == 2 ->
              pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 80)), BI.RSuccess HM.empty]
            _ ->
              pure $ MockSend [BI.RRecord (V.singleton (BoltString "not-an-int")), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
        handler (0x2F, fs) = do
          let qidVal = case fs V.!? 0 of
                Just (PS.PsDictionary m) -> HM.lookup "qid" m
                _                        -> Nothing
          writeIORef discardQidRef qidVal
          pure $ MockSend [BI.RSuccess HM.empty]
        handler _ = pure $ MockSend [BI.RSuccess HM.empty]

    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      bracket (connect vc) close $ \conn -> do
        -- 1. Pure (Bolty :> es, State Int :> es) without IOE: pull 2 outer batches interleaved with inner queryOneWith
        let pureAction :: (Bolty :> es, EState.State Int :> es) => Eff es ([(Int64, Int64)], QueryMeta)
            pureAction = withBoltTransaction $
              withBoltStream (StreamOptions (Just 1)) "OUTER" mempty $ \rs ->
                Stream.fold
                  (Fold.foldlM' (\acc x -> do
                    EState.modify @Int (+ 1)
                    eInner <- queryOneWith (field "m" int64) "INNER" mempty
                    let inner = either (const (-1)) id eInner
                    pure (acc <> [(x, inner)])) (pure []))
                  (Stream.take 2 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
        ((pairs, _meta), stateCount) <- runEff . EState.runState (0 :: Int) . runBolty conn $ pureAction
        pairs `shouldBe` [(7, 70), (8, 80)]
        stateCount `shouldBe` 2
        qids <- readIORef pullQidsRef
        length (filter (== Just (PS.PsInteger 10)) qids) `shouldBe` 2
        readIORef discardQidRef >>= (`shouldBe` Just (PS.PsInteger 10))
        BI.getState conn >>= (`shouldBe` Ready)

        -- 1b. Pure (Bolty :> es) chunk streaming via rsChunks + decodeChunkStream without IOE
        let pureChunkAction :: (Bolty :> es) => Eff es ([V.Vector Int64], QueryMeta)
            pureChunkAction = withBoltTransaction $
              withBoltStream (StreamOptions (Just 2)) "CHUNKS" mempty $ \rs ->
                Stream.fold Fold.toList (decodeChunkStream (field "n" int64) (rsFields rs) (rsChunks rs))
        (decodedChunks, _) <- runEff . runBolty conn $ pureChunkAction
        decodedChunks `shouldBe` [V.fromList [1, 2], V.singleton 3]
        BI.getState conn >>= (`shouldBe` Ready)

        -- 1c. withBoltStream under Effectful.Error.Static.throwError discards cleanly via generalBracket
        writeIORef discardQidRef Nothing
        let abortEff :: (Bolty :> es, EError.Error String :> es) => Eff es ((), QueryMeta)
            abortEff = withBoltTransaction $
              withBoltStream defaultStreamOptions "OUTER" mempty (\_ -> EError.throwError ("eff-abort" :: String))
        (fmap fst <$> (runEff . EError.runErrorNoCallStack @String . runBolty conn $ abortEff))
          >>= (`shouldBe` Left "eff-abort")
        readIORef discardQidRef >>= (`shouldBe` Just (PS.PsInteger 10))
        BI.getState conn >>= (`shouldBe` Ready)

        -- 2. Explicit-TX RUN failure keeps Failed without RESET
        BI.setState conn TXready
        writeIORef resetsRef 0
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_RUN_TX" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure ("Expected SyntaxError, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        -- 3. Explicit-TX PULL failure keeps Failed without RESET; caught PULL failure resurfaces original error without double-logging
        BI.setState conn TXready
        writeIORef resetsRef 0
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_PULL_TX" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure ("Expected ArithmeticError, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        BI.setState conn TXready
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_PULL_TX" mempty (\rs -> do
          _ <- try @Error (Stream.fold Fold.drain (rsRecords rs))
          pure ())) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
            other -> expectationFailure ("Expected resurfaced ArithmeticError, got: " <> show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_PULL_TX"])

        -- 4. Caught inner error leaving conn Failed causes normal outer exit to throw InvalidState Failed "DISCARD" AND fire queryErrorLogger
        BI.setState conn TXready
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "OUTER" mempty (\_ -> do
          _ <- try @Error (BI.queryIO conn "FAIL_INNER")
          pure ())) >>= \case
            Left (InvalidState Failed "DISCARD") -> pure ()
            other -> expectationFailure ("Expected InvalidState Failed DISCARD, got: " <> show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_INNER", "OUTER"])

        -- 5. DecodeError inside withQueryStream discards cleanly and leaves conn Ready
        BI.setState conn Ready
        writeIORef runCountRef 99
        try @DecodeError (withQueryStream defaultStreamOptions conn "BADROW" mempty (\rs ->
          Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))) >>= \case
            Left (TypeMismatch _ _) -> pure ()
            other -> expectationFailure ("Expected TypeMismatch, got: " <> show other)
        BI.getState conn >>= (`shouldBe` Ready)

  it "withQueryStream, withPoolStream, withRoutingStream, and withSessionStream clean up on ExceptT ExitCaseAbort without leaking pool slots" $ liftIO $ do
    discardsRef  <- newIORef (0 :: Int)
    rollbacksRef <- newIORef (0 :: Int)
    eLogsRef     <- newIORef ([] :: [QueryErrorLog])
    let workerHandler (0x10, _) = pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        workerHandler (0x3F, _) = pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
        workerHandler (0x2F, _) = atomicModifyIORef' discardsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        workerHandler (0x13, _) = atomicModifyIORef' rollbacksRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        workerHandler _         = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom workerHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]
          _    -> pure (Just (BI.RSuccess HM.empty))
        ) $ \rPort -> do
        vcW <- mkLoopbackConfig wPort 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
        vcR <- mkLoopbackConfig rPort 2000 Nothing Nothing Nothing
        let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }

        -- 0. Direct withQueryStream under ExceptT abort: discards & leaves conn Ready
        writeIORef discardsRef 0
        bracket (connect vcW) close $ \conn -> do
          (fmap fst <$> runExceptT (withQueryStream defaultStreamOptions conn "Q" mempty (\_ -> throwError ("abort-q" :: String))))
            >>= (`shouldBe` (Left "abort-q" :: Either String ()))
          readIORef discardsRef >>= (`shouldBe` 1)
          BI.getState conn >>= (`shouldBe` Ready)

        -- 1. withPoolStream under ExceptT abort: discards & releases pool slot (second call doesn't deadlock!)
        bracket (createPool vcW pc) destroyPool $ \pool -> do
          writeIORef discardsRef 0
          (fmap fst <$> runExceptT (withPoolStream defaultStreamOptions pool "Q" mempty (\_ -> throwError ("abort" :: String))))
            >>= (`shouldBe` (Left "abort" :: Either String ()))
          readIORef discardsRef >>= (`shouldBe` 1)
          poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
          (res, _) <- withPoolStream defaultStreamOptions pool "Q" mempty (\rs -> Stream.fold Fold.length (Stream.take 1 (rsRecords rs)))
          res `shouldBe` 1

        -- 2. withRoutingStream under ExceptT abort
        bracket (createRoutingPool vcR (defaultRoutingPoolConfig { poolConfig = pc })) destroyRoutingPool $ \rp -> do
          writeIORef discardsRef 0
          (fmap fst <$> runExceptT (withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\_ -> throwError ("abort-r" :: String))))
            >>= (`shouldBe` (Left "abort-r" :: Either String ()))
          readIORef discardsRef >>= (`shouldBe` 1)
          (res, _) <- withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\rs -> Stream.fold Fold.length (Stream.take 1 (rsRecords rs)))
          res `shouldBe` 1

        -- 3. withSessionStream under ExceptT abort: discards, rolls back (via tryRollback), releases slot
        writeIORef discardsRef 0
        writeIORef rollbacksRef 0
        bracket (createPool vcW pc) destroyPool $ \pool -> do
          sess <- createSession pool defaultSessionConfig
          (fmap fst <$> runExceptT (withSessionStream defaultStreamOptions sess WriteAccess "Q" mempty (\_ -> throwError ("abort-s" :: String))))
            >>= (`shouldBe` (Left "abort-s" :: Either String ()))
          readIORef discardsRef >>= (`shouldBe` 1)
          poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
          readIORef rollbacksRef >>= (`shouldBe` 1)
          readIORef eLogsRef >>= (\els -> length els `shouldBe` 0)


writeBatchesTests :: TopSpec
writeBatchesTests = describe "writeBatches, writeBatchesP, writeBoltBatches & writeBoltBatchesP (mock TCP)" $ do
  it "handles batchSize<=0 (with queryErrorLogger), empty stream, exact & partial batches, extraParams override, and pure Bolty :> es" $ liftIO $ do
    seenParamsRef <- newIORef ([] :: [HM.HashMap T.Text PS.Ps])
    failRef       <- newIORef False
    eLogsRef      <- newIORef ([] :: [QueryErrorLog])
    let handler (0x10, fs) = do
          case fs V.!? 1 of
            Just (PS.PsDictionary p) -> atomicModifyIORef' seenParamsRef (\xs -> (xs <> [p], ()))
            _                        -> pure ()
          f <- readIORef failRef
          if f
            then pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.ConstraintValidationFailed" "dup")]
            else pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList V.empty))]
        handler (0x3F, _) = do
          f <- readIORef failRef
          if f then pure (MockSend [BI.RIgnored]) else pure (MockSend [BI.RSuccess HM.empty])
        handler _ = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      bracket (connect vc) close $ \conn -> do
        -- batchSize <= 0 throws WrongMessageFormat and fires queryErrorLogger (both writeBatches and pure writeBoltBatches)
        writeIORef eLogsRef []
        try @Error (writeBatches 0 conn "UNWIND $batch AS x RETURN x" "batch" Stream.nil) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)
        try @Error (runEff . runBolty conn $ writeBoltBatches 0 "UNWIND $batch AS x RETURN x" "batch" Stream.nil) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["UNWIND $batch AS x RETURN x", "UNWIND $batch AS x RETURN x"])

        -- Empty stream executes 0 batches
        n0 <- writeBatches 3 conn "UNWIND $batch AS x CREATE (:N {v: x})" "batch" Stream.nil
        n0 `shouldBe` 0
        readIORef seenParamsRef >>= (\ps -> length ps `shouldBe` 0)

        -- Exact multiple (4 items, batchSize=2 -> 2 batches, no trailing empty batch)
        nExact <- writeBatches 2 conn "UNWIND $batch AS x CREATE (:N {v: x})" "batch"
                    (Stream.fromList (map PS.PsInteger [1 .. 4]))
        nExact `shouldBe` 4
        readIORef seenParamsRef >>= (\ps -> length ps `shouldBe` 2)

        -- Partial batch (5 items, batchSize=2 -> 3 batches: [1,2], [3,4], [5]) and batch overrides extraParams key
        writeIORef seenParamsRef []
        let extras = HM.fromList [("tag", PS.PsString "v1"), ("batch", PS.PsString "overridden")]
        n5 <- writeBatchesP 2 conn "UNWIND $batch AS x CREATE (:N {v: x, t: $tag})" "batch" extras
                (Stream.fromList (map PS.PsInteger [1 .. 5]))
        n5 `shouldBe` 5
        batches <- readIORef seenParamsRef
        length batches `shouldBe` 3
        map (HM.lookup "batch") batches `shouldBe`
          [ Just (PS.PsList (V.fromList [PS.PsInteger 1, PS.PsInteger 2]))
          , Just (PS.PsList (V.fromList [PS.PsInteger 3, PS.PsInteger 4]))
          , Just (PS.PsList (V.fromList [PS.PsInteger 5]))
          ]
        all (\m -> HM.lookup "tag" m == Just (PS.PsString "v1")) batches `shouldBe` True

        -- Pure effectful writeBoltBatches & writeBoltBatchesP inside (Bolty :> es, State Int :> es) without IOE
        writeIORef seenParamsRef []
        let pureIngest :: (Bolty :> es, EState.State Int :> es) => Eff es (Int, Int)
            pureIngest = withBoltTransaction $ do
              let countedStream xs = Stream.mapM (\x -> EState.modify @Int (+ 1) >> pure x) (Stream.fromList xs)
              a <- writeBoltBatches 2 "UNWIND $rows AS x CREATE (:A {v: x})" "rows"
                     (countedStream (map PS.PsInteger [10, 20, 30]))
              b <- writeBoltBatchesP 2 "UNWIND $rows AS x CREATE (:B {v: x, tag: $tag})" "rows"
                     (HM.singleton "tag" (PS.PsString "eff"))
                     (countedStream (map PS.PsInteger [40, 50]))
              pure (a, b)
        ((a, b), count) <- runEff . EState.runState (0 :: Int) . runBolty conn $ pureIngest
        (a, b) `shouldBe` (3, 2)
        count `shouldBe` 5
        effBatches <- readIORef seenParamsRef
        case effBatches of
          [b1, b2, b3] -> do
            HM.lookup "rows" b1 `shouldBe` Just (PS.PsList (V.fromList [PS.PsInteger 10, PS.PsInteger 20]))
            HM.lookup "rows" b2 `shouldBe` Just (PS.PsList (V.fromList [PS.PsInteger 30]))
            HM.lookup "rows" b3 `shouldBe` Just (PS.PsList (V.fromList [PS.PsInteger 40, PS.PsInteger 50]))
            HM.lookup "tag" b3  `shouldBe` Just (PS.PsString "eff")
          other -> expectationFailure ("Expected 3 effectful batches, got: " <> show (length other))
        BI.getState conn >>= (`shouldBe` Ready)

        -- Error fires queryErrorLogger
        writeIORef eLogsRef []
        writeIORef failRef True
        try @Error (writeBatches 2 conn "FAIL_BATCH" "batch" (Stream.fromList [PS.PsInteger 1])) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ConstraintValidationFailed" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_BATCH"])


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions spec
