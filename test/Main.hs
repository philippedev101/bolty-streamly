module Main (main) where

import           Test.Sandwich                   hiding ((:>), Failure)

import           Control.Exception               (IOException, SomeException, bracket, try)
import           Control.Monad.Except            (runExceptT, throwError)
import           Control.Monad.IO.Class          (liftIO)
import           Data.Int                        (Int64)
import           Data.IORef                      (atomicModifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.HashMap.Lazy               as H
import qualified Data.PackStream.Ps              as PS
import qualified Data.Text                       as T
import qualified Data.Vector                     as V
import           Effectful                       (Eff, runEff, (:>))
import qualified Effectful.Error.Static          as EError
import qualified Effectful.State.Static.Local    as EState
import qualified Streamly.Data.Fold              as Fold
import qualified Streamly.Data.Stream            as Stream

import           Database.Bolty                     (AccessMode(..), Bolt(..), Bolty,
                                                     DecodeError(..), Error(..), PoolConfig(..),
                                                     PoolCounters(..), QueryErrorLog(..),
                                                     QueryLog(..), QueryMeta, RoutingPoolConfig(..),
                                                     ValidationStrategy(..), close, connect,
                                                     createPool, createRoutingPool, createSession,
                                                     defaultPoolConfig, defaultRoutingPoolConfig,
                                                     defaultSessionConfig, destroyPool,
                                                     destroyRoutingPool, field, int64, poolCounters,
                                                     queryOneWith, runBolty, withBoltTransaction)
import           Database.Bolty.Connection          (queryIO, requestRunStreamWithModeIO)
import           Database.Bolty.Connection.Pipe     (getState, setState)
import qualified Database.Bolty.Connection.Type     as CT
import           Database.Bolty.Message.Response    (Failure(..), Response(..))
import           Database.Bolty.Notification        (Notification(..))
import           Database.Bolty.Streamly

import           Test.Streamly.MockServer           (MockReply(..), mkLoopbackConfig,
                                                     mkRoutingTableResp, withMockBoltServer,
                                                     withMockBoltServerCustom)
import           Test.Streamly.RoutingSessionSpec   (routingAndSessionWireTests)


spec :: TopSpec
spec = do
  pureDecodeTests
  cursorAndBracketWireTests
  pullStreamAndWriteBatchesTests
  routingAndSessionWireTests


pureDecodeTests :: TopSpec
pureDecodeTests = describe "Pure stream decoders" $ do
  it "decodeStreamEither and decodeChunkStreamEither surface exact TypeMismatch without aborting" $ liftIO $ do
    let cols = V.fromList ["n"]
        rows = [ V.fromList [BoltInteger 1]
               , V.fromList [BoltString "bad"]
               , V.fromList [BoltInteger 3]
               ]
    res <- Stream.fold Fold.toList $ decodeStreamEither (field "n" int64) cols (Stream.fromList rows)
    case res of
      [Right 1, Left (TypeMismatch _ _), Right 3] -> pure ()
      other -> expectationFailure ("Unexpected decodeStreamEither result: " <> show other)

    let chunks = [ V.fromList [V.fromList [BoltInteger 10], V.fromList [BoltString "oops"]]
                 , V.fromList [V.fromList [BoltInteger 20]]
                 ]
    cRes <- Stream.fold Fold.toList $ decodeChunkStreamEither (field "n" int64) cols (Stream.fromList chunks)
    case cRes of
      [v1, v2] -> do
        case V.toList v1 of
          [Right 10, Left (TypeMismatch _ _)] -> pure ()
          other -> expectationFailure (show other)
        v2 `shouldBe` V.singleton (Right 20)
      other -> expectationFailure (show other)

  it "decodeStream and decodeChunkStream decode valid streams and throw TypeMismatch on malformed rows" $ liftIO $ do
    let cols = V.fromList ["n"]
        good = [V.fromList [BoltInteger 1], V.fromList [BoltInteger 2]]
        bad  = [V.fromList [BoltInteger 1], V.fromList [BoltString "nope"]]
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
  it "streams multi-batch PULL, empty results, soFetchSize=-1, unconsumed DISCARD, queryStreamPAsEither, and error logging" $ liftIO $ do
    modeRef     <- newIORef ("multi" :: String)
    batchRef    <- newIORef (0 :: Int)
    discardsRef <- newIORef (0 :: Int)
    qLogsRef    <- newIORef ([] :: [QueryLog])
    eLogsRef    <- newIORef ([] :: [QueryErrorLog])
    notifsRef   <- newIORef ([] :: [Notification])
    let notifPs = PS.PsDictionary $ H.fromList
          [ ("code", PS.PsString "Neo.ClientNotification.Test")
          , ("title", PS.PsString "Notice")
          , ("description", PS.PsString "desc")
          , ("severity", PS.PsString "INFORMATION")
          ]
        handler (0x10, _) = do
          m <- readIORef modeRef
          writeIORef batchRef 0
          case m of
            "run-fail" -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad cypher")]
            _          -> pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, _) = do
          m <- readIORef modeRef
          b <- atomicModifyIORef' batchRef (\c -> (c + 1, c + 1))
          case (m, b) of
            ("empty", _)     -> pure $ MockSend [RSuccess H.empty]
            ("either", _)    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RRecord (V.singleton (BoltString "bad")), RSuccess H.empty]
            ("pull-fail", 1) -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
            ("pull-fail", _) -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.ArithmeticError" "/ by zero")]
            ("multi", 1)     -> pure $ MockSend [RRecord (V.singleton (BoltInteger 10)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
            ("multi", 2)     -> pure $ MockSend [RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
            ("multi", _)     -> pure $ MockSend [RRecord (V.singleton (BoltInteger 20)), RSuccess (H.singleton "notifications" (PS.PsList (V.singleton notifPs)))]
            _                -> pure $ MockSend [RSuccess H.empty]
        handler (0x2F, _) = atomicModifyIORef' discardsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        handler _ = pure $ MockSend [RSuccess H.empty]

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

        -- 3. Unconsumed stream normal exit sends DISCARD and leaves conn Ready
        writeIORef modeRef "multi"
        writeIORef discardsRef 0
        ((), _) <- withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\_ -> pure ())
        readIORef discardsRef >>= (`shouldBe` 1)
        getState conn >>= (`shouldBe` CT.Ready)

        -- 4. queryStreamPAsEither yields Right/Left without aborting
        writeIORef modeRef "either"
        sEither <- queryStreamPAsEither (field "n" int64) conn "UNWIND [1, 'bad'] AS n RETURN n" mempty
        Stream.fold Fold.toList sEither >>= \case
          [Right 1, Left (TypeMismatch _ _)] -> pure ()
          other -> expectationFailure ("Unexpected queryStreamPAsEither: " <> show other)
        getState conn >>= (`shouldBe` CT.Ready)

        -- 5. Invalid soFetchSize & invalid conn.fetchSize fire queryErrorLogger and throw WrongMessageFormat
        writeIORef eLogsRef []
        try @Error (withQueryStream (StreamOptions (Just 0)) conn "RETURN 1" mempty (\_ -> pure ())) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)
        try @Error (withQueryStream defaultStreamOptions (conn { CT.fetchSize = 0 }) "RETURN 1" mempty (\_ -> pure ())) >>= \case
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
        getState conn >>= (`shouldBe` CT.Ready)

        -- 7. Mid-PULL failure fires queryErrorLogger and recovers auto-commit conn to Ready
        writeIORef modeRef "pull-fail"
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "DIV0" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["DIV0"])
        getState conn >>= (`shouldBe` CT.Ready)

  it "propagates real DISCARD failure (auto-commit -> Ready, explicit TX -> Failed, TCP drop -> Defunct), suppresses unwind logs, isolates logger" $ liftIO $ do
    discardModeRef <- newIORef ("failure" :: String)
    resetsRef      <- newIORef (0 :: Int)
    eLogsRef       <- newIORef ([] :: [QueryErrorLog])
    notifsRef      <- newIORef ([] :: [Notification])
    let notifPs = PS.PsList $ V.singleton $ PS.PsDictionary $ H.fromList
          [ ("code", PS.PsString "Neo.ClientNotification.Statement.CartesianProduct")
          , ("title", PS.PsString "Cartesian product")
          , ("description", PS.PsString "Cartesian product")
          , ("severity", PS.PsString "WARNING")
          ]
        handler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        handler (0x10, _) = pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, _) = pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
        handler (0x2F, _) = readIORef discardModeRef >>= \case
          "failure" -> pure $ MockSend [RFailure (Failure "Neo.TransientError.Transaction.DeadlockDetected" "discard deadlock")]
          "close"   -> pure MockClose
          _         -> pure $ MockSend [RSuccess (H.singleton "notifications" notifPs)]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      -- 1. Auto-commit RFailure on DISCARD: real error propagates, resets to Ready, logged once
      bracket (connect vc) close $ \conn -> do
        try @Error (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
            other -> expectationFailure ("Expected DeadlockDetected from DISCARD, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Ready)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 1)

      -- 2. Explicit-TX RFailure on DISCARD: real error propagates, stays Failed without RESET
      writeIORef eLogsRef []
      writeIORef resetsRef 0
      bracket (connect vc) close $ \conn -> do
        setState conn CT.TXready
        try @Error (withQueryStream defaultStreamOptions conn "RETURN 1" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
            other -> expectationFailure ("Expected DeadlockDetected in TX DISCARD, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Failed)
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
        getState conn >>= (`shouldBe` CT.Defunct)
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
    let handler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        handler (0x10, fs) = do
          let cypher = case fs V.!? 0 of { Just (PS.PsString t) -> t; _ -> "" }
          writeIORef lastRunRef cypher
          case cypher of
            "FAIL_RUN_TX" ->
              pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad tx run")]
            "FAIL_INNER" ->
              pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad inner")]
            "FAIL_PULL_TX" ->
              pure $ MockSend [RSuccess (H.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 99)])]
            "CHUNKS" -> do
              writeIORef chunkBatchRef 0
              pure $ MockSend [RSuccess (H.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 20)])]
            "OUTER" ->
              pure $ MockSend [RSuccess (H.fromList [("fields", PS.PsList (V.singleton (PS.PsString "n"))), ("qid", PS.PsInteger 10)])]
            "INNER" -> do
              n <- atomicModifyIORef' runCountRef (\c -> (c + 1, c + 1))
              pure $ MockSend [RSuccess (H.fromList [("fields", PS.PsList (V.singleton (PS.PsString "m"))), ("qid", PS.PsInteger (10 + fromIntegral n))])]
            _ ->
              pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, fs) = do
          let qidVal = case fs V.!? 0 of
                Just (PS.PsDictionary m) -> H.lookup "qid" m
                _                        -> Nothing
          atomicModifyIORef' pullQidsRef (\xs -> (xs <> [qidVal], ()))
          curN <- readIORef runCountRef
          lastRun <- readIORef lastRunRef
          case qidVal of
            _ | lastRun == "FAIL_INNER" ->
              pure $ MockSend [RIgnored]
            Just (PS.PsInteger 10) -> do
              b <- atomicModifyIORef' outerBatchRef (\c -> (c + 1, c + 1))
              let val = if b == 1 then 7 else 8
              pure $ MockSend [RRecord (V.singleton (BoltInteger val)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
            Just (PS.PsInteger 20) -> do
              b <- atomicModifyIORef' chunkBatchRef (\c -> (c + 1, c + 1))
              if b == 1
                then pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RRecord (V.singleton (BoltInteger 2)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
                else pure $ MockSend [RRecord (V.singleton (BoltInteger 3)), RSuccess H.empty]
            Just (PS.PsInteger 99) ->
              pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.ArithmeticError" "tx pull fail")]
            _ | curN == 1 ->
              pure $ MockSend [RRecord (V.singleton (BoltInteger 70)), RSuccess H.empty]
            _ | curN == 2 ->
              pure $ MockSend [RRecord (V.singleton (BoltInteger 80)), RSuccess H.empty]
            _ ->
              pure $ MockSend [RRecord (V.singleton (BoltString "not-an-int")), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
        handler (0x2F, fs) = do
          let qidVal = case fs V.!? 0 of
                Just (PS.PsDictionary m) -> H.lookup "qid" m
                _                        -> Nothing
          writeIORef discardQidRef qidVal
          pure $ MockSend [RSuccess H.empty]
        handler _ = pure $ MockSend [RSuccess H.empty]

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
        getState conn >>= (`shouldBe` CT.Ready)

        -- 1b. Pure (Bolty :> es) chunk streaming via rsChunks + decodeChunkStream without IOE
        let pureChunkAction :: (Bolty :> es) => Eff es ([V.Vector Int64], QueryMeta)
            pureChunkAction = withBoltTransaction $
              withBoltStream (StreamOptions (Just 2)) "CHUNKS" mempty $ \rs ->
                Stream.fold Fold.toList (decodeChunkStream (field "n" int64) (rsFields rs) (rsChunks rs))
        (decodedChunks, _) <- runEff . runBolty conn $ pureChunkAction
        decodedChunks `shouldBe` [V.fromList [1, 2], V.singleton 3]
        getState conn >>= (`shouldBe` CT.Ready)

        -- 1c. withBoltStream under Effectful.Error.Static.throwError discards cleanly via generalBracket
        writeIORef discardQidRef Nothing
        let abortEff :: (Bolty :> es, EError.Error String :> es) => Eff es ((), QueryMeta)
            abortEff = withBoltTransaction $
              withBoltStream defaultStreamOptions "OUTER" mempty (\_ -> EError.throwError ("eff-abort" :: String))
        (fmap fst <$> (runEff . EError.runErrorNoCallStack @String . runBolty conn $ abortEff))
          >>= (`shouldBe` Left "eff-abort")
        readIORef discardQidRef >>= (`shouldBe` Just (PS.PsInteger 10))
        getState conn >>= (`shouldBe` CT.Ready)

        -- 2. Explicit-TX RUN failure keeps Failed without RESET
        setState conn CT.TXready
        writeIORef resetsRef 0
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_RUN_TX" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure ("Expected SyntaxError, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        -- 3. Explicit-TX PULL failure keeps Failed without RESET; caught PULL failure resurfaces original error without double-logging
        setState conn CT.TXready
        writeIORef resetsRef 0
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_PULL_TX" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure ("Expected ArithmeticError, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        setState conn CT.TXready
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "FAIL_PULL_TX" mempty (\rs -> do
          _ <- try @Error (Stream.fold Fold.drain (rsRecords rs))
          pure ())) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
            other -> expectationFailure ("Expected resurfaced ArithmeticError, got: " <> show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_PULL_TX"])

        -- 4. Caught inner error leaving conn Failed causes normal outer exit to throw InvalidState Failed "DISCARD" AND fire queryErrorLogger
        setState conn CT.TXready
        writeIORef eLogsRef []
        try @Error (withQueryStream defaultStreamOptions conn "OUTER" mempty (\_ -> do
          _ <- try @Error (queryIO conn "FAIL_INNER")
          pure ())) >>= \case
            Left (InvalidState CT.Failed "DISCARD") -> pure ()
            other -> expectationFailure ("Expected InvalidState Failed DISCARD, got: " <> show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_INNER", "OUTER"])

        -- 5. queryStreamPAs synchronously discards on DecodeError, leaving conn Ready
        setState conn CT.Ready
        writeIORef runCountRef 99
        s <- queryStreamPAs (field "n" int64) conn "BADROW" mempty
        try @DecodeError (Stream.fold Fold.toList s) >>= \case
          Left (TypeMismatch _ _) -> pure ()
          other -> expectationFailure ("Expected TypeMismatch, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Ready)

  it "withQueryStream, withPoolStream, withRoutingStream, and withSessionStream clean up on ExceptT ExitCaseAbort without leaking pool slots" $ liftIO $ do
    discardsRef  <- newIORef (0 :: Int)
    rollbacksRef <- newIORef (0 :: Int)
    eLogsRef     <- newIORef ([] :: [QueryErrorLog])
    let workerHandler (0x10, _) = pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        workerHandler (0x3F, _) = pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
        workerHandler (0x2F, _) = atomicModifyIORef' discardsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        workerHandler (0x13, _) = atomicModifyIORef' rollbacksRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        workerHandler _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom workerHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]
          _    -> pure (Just (RSuccess H.empty))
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
          getState conn >>= (`shouldBe` CT.Ready)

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


pullStreamAndWriteBatchesTests :: TopSpec
pullStreamAndWriteBatchesTests = describe "pullStream & writeBatches (mock TCP)" $ do
  it "pullStream handles invalid state/fetchSize, multi-batch Streaming & TXstreaming completion, RFailure/RIgnored, Defunct & Disconnected" $ liftIO $ do
    modeRef   <- newIORef ("multi" :: String)
    batchRef  <- newIORef (0 :: Int)
    resetsRef <- newIORef (0 :: Int)
    let handler (0x10, _) = pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        handler (0x3F, _) = do
          m <- readIORef modeRef
          b <- atomicModifyIORef' batchRef (\c -> (c + 1, c + 1))
          case (m, b) of
            ("multi", 1)    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
            ("multi", _)    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 2)), RSuccess H.empty]
            ("tx-done", _)  -> pure $ MockSend [RRecord (V.singleton (BoltInteger 3)), RSuccess H.empty]
            ("ignored", _)  -> pure $ MockSend [RIgnored]
            ("failure", _)  -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.ArithmeticError" "div0")]
            ("close", _)    -> pure MockClose
            _               -> pure $ MockSend [RSuccess H.empty]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing Nothing Nothing
      bracket (connect vc) close $ \conn -> do
        -- Invalid fetchSize & invalid initial Ready state rejected before touching wire
        try @Error (pullStream (conn { CT.fetchSize = 0 })) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          Left other -> expectationFailure ("Expected WrongMessageFormat for fetchSize=0, got: " <> show other)
          Right _    -> expectationFailure "Expected WrongMessageFormat for fetchSize=0, got Right"
        try @Error (pullStream (conn { CT.fetchSize = -2 })) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          Left other -> expectationFailure ("Expected WrongMessageFormat for fetchSize=-2, got: " <> show other)
          Right _    -> expectationFailure "Expected WrongMessageFormat for fetchSize=-2, got Right"
        try @Error (pullStream conn) >>= \case
          Left (InvalidState CT.Ready "PULL") -> pure ()
          Left other -> expectationFailure ("Expected InvalidState Ready PULL, got: " <> show other)
          Right _    -> expectationFailure "Expected InvalidState Ready PULL, got Right"

        -- Multi-batch pullStream in auto-commit Streaming state -> Ready
        _ <- requestRunStreamWithModeIO conn ReadAccess "RETURN 1" mempty
        s <- pullStream conn
        recs <- Stream.fold Fold.toList s
        length recs `shouldBe` 2
        getState conn >>= (`shouldBe` CT.Ready)

        -- TXstreaming normal completion -> TXready
        writeIORef modeRef "tx-done"
        setState conn CT.TXstreaming
        sTxOk <- pullStream conn
        txRecs <- Stream.fold Fold.toList sTxOk
        length txRecs `shouldBe` 1
        getState conn >>= (`shouldBe` CT.TXready)

        -- Auto-commit RFailure runs safeReset -> Ready
        writeIORef modeRef "failure"
        writeIORef resetsRef 0
        setState conn CT.Streaming
        sAutoFail <- pullStream conn
        try @Error (Stream.fold Fold.toList sAutoFail) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure ("Expected ArithmeticError, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Ready)
        readIORef resetsRef >>= (`shouldBe` 1)

        -- Auto-commit RIgnored runs safeReset -> Ready
        writeIORef modeRef "ignored"
        writeIORef resetsRef 0
        setState conn CT.Streaming
        sAutoIgn <- pullStream conn
        try @Error (Stream.fold Fold.toList sAutoIgn) >>= \case
          Left ResponseErrorIgnored -> pure ()
          other -> expectationFailure ("Expected ResponseErrorIgnored, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Ready)
        readIORef resetsRef >>= (`shouldBe` 1)

        -- RIgnored inside TXstreaming sets Failed and must NOT send RESET
        writeIORef modeRef "ignored"
        writeIORef resetsRef 0
        setState conn CT.TXstreaming
        sTx <- pullStream conn
        try @Error (Stream.fold Fold.toList sTx) >>= \case
          Left ResponseErrorIgnored -> pure ()
          other -> expectationFailure ("Expected ResponseErrorIgnored, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        -- RFailure inside TXstreaming sets Failed and must NOT send RESET
        writeIORef modeRef "failure"
        writeIORef resetsRef 0
        setState conn CT.TXstreaming
        sTxFail <- pullStream conn
        try @Error (Stream.fold Fold.toList sTxFail) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
          other -> expectationFailure ("Expected ArithmeticError in TXstreaming, got: " <> show other)
        getState conn >>= (`shouldBe` CT.Failed)
        readIORef resetsRef >>= (`shouldBe` 0)

        -- Wire drop in Streaming marks Defunct
        writeIORef modeRef "close"
        setState conn CT.Streaming
        sDrop <- pullStream conn
        try @IOException (Stream.fold Fold.toList sDrop) >>= \case
          Left _ -> pure ()
          Right _ -> expectationFailure "Expected IOException on MockClose in Streaming pullStream"
        getState conn >>= (`shouldBe` CT.Defunct)

      -- Disconnected is preserved (not overwritten to Defunct) if wire fails after state becomes Disconnected
      bracket (connect vc) close $ \conn -> do
        writeIORef modeRef "close"
        setState conn CT.Streaming
        sDisc <- pullStream conn
        setState conn CT.Disconnected
        try @IOException (Stream.fold Fold.toList sDisc) >>= \case
          Left _ -> pure ()
          Right _ -> expectationFailure "Expected IOException on MockClose in Disconnected pullStream"
        getState conn >>= (`shouldBe` CT.Disconnected)

  it "writeBatches / writeBatchesP handle batchSize<=0, empty stream, exact & partial batches, extraParams override, and queryErrorLogger" $ liftIO $ do
    seenParamsRef <- newIORef ([] :: [H.HashMap T.Text PS.Ps])
    failRef       <- newIORef False
    eLogsRef      <- newIORef ([] :: [QueryErrorLog])
    let handler (0x10, fs) = do
          case fs V.!? 1 of
            Just (PS.PsDictionary p) -> atomicModifyIORef' seenParamsRef (\xs -> (xs <> [p], ()))
            _                        -> pure ()
          f <- readIORef failRef
          if f
            then pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.ConstraintValidationFailed" "dup")]
            else pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList V.empty))]
        handler (0x3F, _) = do
          f <- readIORef failRef
          if f then pure (MockSend [RIgnored]) else pure (MockSend [RSuccess H.empty])
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      bracket (connect vc) close $ \conn -> do
        -- batchSize <= 0 throws WrongMessageFormat
        try @Error (writeBatches 0 conn "UNWIND $batch AS x RETURN x" "batch" Stream.nil) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)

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
        let extras = H.fromList [("tag", PS.PsString "v1"), ("batch", PS.PsString "overridden")]
        n5 <- writeBatchesP 2 conn "UNWIND $batch AS x CREATE (:N {v: x, t: $tag})" "batch" extras
                (Stream.fromList (map PS.PsInteger [1 .. 5]))
        n5 `shouldBe` 5
        batches <- readIORef seenParamsRef
        length batches `shouldBe` 3
        map (H.lookup "batch") batches `shouldBe`
          [ Just (PS.PsList (V.fromList [PS.PsInteger 1, PS.PsInteger 2]))
          , Just (PS.PsList (V.fromList [PS.PsInteger 3, PS.PsInteger 4]))
          , Just (PS.PsList (V.fromList [PS.PsInteger 5]))
          ]
        all (\m -> H.lookup "tag" m == Just (PS.PsString "v1")) batches `shouldBe` True

        -- Error fires queryErrorLogger
        writeIORef failRef True
        try @Error (writeBatches 2 conn "FAIL_BATCH" "batch" (Stream.fromList [PS.PsInteger 1])) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.ConstraintValidationFailed" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef eLogsRef >>= (\es -> map qelCypher es `shouldBe` ["FAIL_BATCH"])



main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions spec
