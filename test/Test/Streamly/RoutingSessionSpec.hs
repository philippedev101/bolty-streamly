module Test.Streamly.RoutingSessionSpec
  ( routingAndSessionWireTests
  ) where

import           Test.Sandwich            hiding (Failure, (:>))

import           Control.Exception        (IOException, SomeException, bracket, try)
import           Control.Monad.Except     (ExceptT, runExceptT, throwError)
import           Control.Monad.IO.Class   (liftIO)
import qualified Data.HashMap.Strict      as HM
import           Data.IORef               (atomicModifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.PackStream.Ps       as PS
import qualified Data.Text                as T
import qualified Data.Vector              as V
import qualified Streamly.Data.Fold       as Fold
import qualified Streamly.Data.Stream     as Stream

import           Database.Bolty           (AccessMode(..), Bolt(..), Error(..), PoolConfig(..),
                                           PoolCounters(..), QueryErrorLog(..), QueryMeta(..),
                                           QueryStats(..), RoutingPoolConfig(..), SessionConfig(..),
                                           TxConfig(..), TxDecision(..), TxOutcome(..),
                                           ValidationStrategy(..), createPool, createRoutingPool,
                                           createRoutingSession, createSession, defaultPoolConfig,
                                           defaultRoutingPoolConfig, defaultSessionConfig,
                                           defaultTxConfig, destroyPool, destroyRoutingPool, field,
                                           getLastBookmarks, int64, poolCounters, retryConfig)
import qualified Database.Bolty.Internal  as BI
import           Database.Bolty.Pool      (RetryConfig(..))
import           Database.Bolty.Streamly

import           Test.Streamly.MockServer (MockReply(..), mkLoopbackConfig, mkRoutingTableResp,
                                           withMockBoltServer, withMockBoltServerCustom,
                                           withRefusingPort, withSilentTcpServer)


routingAndSessionWireTests :: TopSpec
routingAndSessionWireTests = describe "Routing rpRoutingDb, invalidation & Session TxConfig/TxOutcome (mock TCP)" $ do
  it "withRoutingStream forwards rpRoutingDb + mode, handles non-happy RUN frames, and invalidates only on routing errors" $ liftIO $ do
    runExtraRef   <- newIORef (Nothing :: Maybe (HM.HashMap T.Text PS.Ps))
    failAtRef     <- newIORef ("none" :: String)
    routeCallsRef <- newIORef (0 :: Int)
    routerAddrRef <- newIORef ("" :: T.Text)
    let notLeader = BI.RFailure (BI.Failure "Neo.ClientError.Cluster.NotALeader" "demoted")
        wHandler (0x10, fs) = do
          case fs V.!? 2 of
            Just (PS.PsDictionary ex) -> writeIORef runExtraRef (Just ex)
            _                         -> pure ()
          readIORef failAtRef >>= \case
            "run"           -> pure $ MockSend [notLeader]
            "run-syntax"    -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.SyntaxError" "bad syntax")]
            "run-ignored"   -> pure $ MockSend [BI.RIgnored]
            "run-malformed" -> pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsInteger 999))]
            "run-record"    -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 1))]
            "run-drop"      -> pure MockClose
            _               -> pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        wHandler (0x3F, _) = readIORef failAtRef >>= \case
          "pull"    -> pure $ MockSend [notLeader]
          "discard" -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 42)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
          _         -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 42)), BI.RSuccess HM.empty]
        wHandler (0x2F, _) = readIORef failAtRef >>= \case
          "discard" -> pure $ MockSend [notLeader]
          _         -> pure $ MockSend [BI.RSuccess HM.empty]
        wHandler (0x12, _) = readIORef failAtRef >>= \case
          "commit" -> pure $ MockSend [notLeader]
          _        -> pure $ MockSend [BI.RSuccess (HM.singleton "bookmark" (PS.PsString "bm-r"))]
        wHandler _ = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom wHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      let rHandler 0x66 = do
            rAddr <- readIORef routerAddrRef
            _ <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
            pure $ Just $ mkRoutingTableResp 300 [rAddr] [wAddr] [wAddr]
          rHandler _ = pure (Just (BI.RSuccess HM.empty))
      withMockBoltServer rHandler $ \rPort -> do
        writeIORef routerAddrRef ("127.0.0.1:" <> T.pack (show rPort))
        vc <- mkLoopbackConfig rPort 2000 Nothing Nothing Nothing
        let rpc = defaultRoutingPoolConfig { routingDb = Just "analytics", poolConfig = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          -- withRoutingStream forwards db="analytics" and mode="r"
          (vals, _) <- withRoutingStream defaultStreamOptions rp ReadAccess "RETURN 42 AS n" mempty $ \rs ->
            Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
          vals `shouldBe` [42]
          readIORef runExtraRef >>= \case
            Just ex -> do
              HM.lookup "db" ex   `shouldBe` Just (PS.PsString "analytics")
              HM.lookup "mode" ex `shouldBe` Just (PS.PsString "r")
            Nothing -> expectationFailure "Expected RUN extra dict"
          readIORef routeCallsRef >>= (`shouldBe` 1)

          -- Non-routing SyntaxError must NOT invalidate cached routing table (routeCalls stays 1!)
          writeIORef failAtRef "run-syntax"
          try @Error (withRoutingStream defaultStreamOptions rp WriteAccess "BAD" mempty (\_ -> pure ())) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 1)

          -- requestRunStreamWithModeDbIO non-happy branches (RIgnored, malformed RSuccess, RRecord, wire drop)
          writeIORef failAtRef "run-ignored"
          try @Error (withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\_ -> pure ())) >>= \case
            Left ResponseErrorIgnored -> pure ()
            other -> expectationFailure ("Expected ResponseErrorIgnored, got: " <> show other)
          writeIORef failAtRef "run-malformed"
          try @Error (withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\_ -> pure ())) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            other -> expectationFailure ("Expected WrongMessageFormat on bad fields, got: " <> show other)
          writeIORef failAtRef "run-record"
          try @Error (withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\_ -> pure ())) >>= \case
            Left ResponseErrorRecords -> pure ()
            other -> expectationFailure ("Expected ResponseErrorRecords, got: " <> show other)
          writeIORef failAtRef "run-drop"
          try @IOException (withRoutingStream defaultStreamOptions rp ReadAccess "Q" mempty (\_ -> pure ())) >>= \case
            Left _ -> pure ()
            Right _ -> expectationFailure "Expected IOException on RUN wire drop"
          writeIORef failAtRef "none"

          -- 1. NotALeader on RUN invalidates cached routing table (routeCalls 1 -> 2)
          writeIORef failAtRef "run"
          try @Error (withRoutingStream defaultStreamOptions rp WriteAccess "CREATE ()" mempty (\_ -> pure ())) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 2)

          -- 2. NotALeader on PULL invalidates cached routing table (routeCalls 2 -> 3)
          writeIORef failAtRef "pull"
          try @Error (withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 3)

          -- 3. NotALeader on DISCARD invalidates cached routing table (routeCalls 3 -> 4)
          writeIORef failAtRef "discard"
          try @Error (withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withRoutingStream defaultStreamOptions rp WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 4)

          -- 4. NotALeader on routed session COMMIT invalidates cached routing table (routeCalls 4 -> 5)
          sess <- createRoutingSession rp (defaultSessionConfig { database = Just "analytics" })
          writeIORef failAtRef "commit"
          try @Error (withSessionStream defaultStreamOptions sess WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 5)

          -- 5. NotALeader on routed withSessionStreamOutcome COMMIT propagates & invalidates (routeCalls 5 -> 6)
          writeIORef failAtRef "commit"
          try @Error (withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 42 AS n" mempty (\rs -> do
            xs <- Stream.fold Fold.toList (rsRecords rs)
            pure (xs, CommitTx))) >>= \case
              Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
              other -> expectationFailure ("Expected NotALeader from withSessionStreamOutcome, got: " <> show other)
          writeIORef failAtRef "none"
          _ <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 6)

  it "withSessionStream and withSessionStreamConfig handle pre-BEGIN retries, full TxConfig forwarding, DB validation, bookmarks, unwind, and routed failover" $ liftIO $ do
    beginModeRef   <- newIORef ("drop-once" :: String)
    beginCallsRef  <- newIORef (0 :: Int)
    beginExtraRef  <- newIORef ([] :: [HM.HashMap T.Text PS.Ps])
    commitModeRef  <- newIORef ("ok" :: String)
    commitCountRef <- newIORef (0 :: Int)
    rollbackRef    <- newIORef (0 :: Int)
    telCountRef    <- newIORef (0 :: Int)
    eLogsRef       <- newIORef ([] :: [QueryErrorLog])
    let telHints = HM.singleton "hints" (PS.PsDictionary (HM.singleton "telemetry.enabled" (PS.PsBoolean True)))
        extractBookmarks ex = case HM.lookup "bookmarks" ex of
          Just (PS.PsList vs) -> [t | PS.PsString t <- V.toList vs]
          _                   -> []
        directHandler (0x01, _) = pure $ MockSend [BI.RSuccess telHints]
        directHandler (0x11, fs) = do
          _ <- atomicModifyIORef' beginCallsRef (\c -> (c + 1, c + 1))
          case fs V.!? 0 of
            Just (PS.PsDictionary m) -> atomicModifyIORef' beginExtraRef (\xs -> (xs <> [m], ()))
            _                        -> pure ()
          m <- atomicModifyIORef' beginModeRef (\cur ->
            case cur of
              "drop-once"      -> ("ok", "drop-once")
              "transient-once" -> ("ok", "transient-once")
              other            -> (other, other))
          case m of
            "drop-once"      -> pure MockClose
            "drop-always"    -> pure MockClose
            "transient-once" -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting")]
            "unauth"         -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Security.Unauthorized" "denied")]
            _                -> pure $ MockSend [BI.RSuccess HM.empty]
        directHandler (0x10, _) = pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        directHandler (0x3F, _) = pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 9)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
        directHandler (0x2F, _) = pure $ MockSend [BI.RSuccess HM.empty]
        directHandler (0x12, _) = readIORef commitModeRef >>= \case
          "fail" -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.TransientError.Transaction.DeadlockDetected" "commit deadlock")]
          _ -> do
            n <- atomicModifyIORef' commitCountRef (\c -> (c + 1, c + 1))
            pure $ MockSend [BI.RSuccess (HM.singleton "bookmark" (PS.PsString ("bm-" <> T.pack (show n))))]
        directHandler (0x13, _) = atomicModifyIORef' rollbackRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        directHandler (0x54, _) = atomicModifyIORef' telCountRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        directHandler _         = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom directHandler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing (Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))) Nothing
      let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        sess <- createSession pool (defaultSessionConfig { database = Just "customdb" })
        -- 1. First BEGIN drops stale socket -> retries -> early take -> DISCARD -> COMMIT -> bookmark saved + db="customdb" forwarded!
        (vals, _) <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 9 AS n" mempty $ \rs ->
          Stream.fold Fold.toList (Stream.take 1 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
        vals `shouldBe` [9]
        readIORef commitCountRef >>= (`shouldBe` 1)
        getLastBookmarks sess >>= (`shouldBe` ["bm-1"])
        readIORef beginExtraRef >>= \case
          (ex1:_) -> HM.lookup "db" ex1 `shouldBe` Just (PS.PsString "customdb")
          []      -> expectationFailure "Expected BEGIN extra dict"

        -- 2. DirectPool sRetry retries transient BEGIN DatabaseUnavailable, forwards ["bm-1"], and does NOT resend TELEMETRY
        writeIORef beginExtraRef []
        writeIORef beginModeRef "transient-once"
        _ <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 9 AS n" mempty (\rs -> Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))
        readIORef beginExtraRef >>= (\exs -> map extractBookmarks exs `shouldBe` [["bm-1"], ["bm-1"]])
        getLastBookmarks sess >>= (`shouldBe` ["bm-2"])
        readIORef telCountRef >>= (`shouldBe` 1)

        -- 2a. withSessionStreamConfig forwards all 6 TxConfig fields (and merges extra bookmarks), rejects mismatched txDatabase
        writeIORef beginExtraRef []
        let richTx = defaultTxConfig
              { txMode      = ReadAccess
              , txTimeout   = Just 3500
              , txMetadata  = HM.singleton "trace" (PS.PsString "req-7")
              , txBookmarks = V.singleton "bm-extra"
              , txDatabase  = Just "customdb"
              , txImpUser   = Just "alice"
              }
        (rVals, _) <- withSessionStreamConfig defaultStreamOptions sess richTx "RETURN 9 AS n" mempty $ \rs ->
          Stream.fold Fold.toList (Stream.take 1 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
        rVals `shouldBe` [9]
        readIORef beginExtraRef >>= \case
          [ex] -> do
            HM.lookup "mode" ex        `shouldBe` Just (PS.PsString "r")
            HM.lookup "tx_timeout" ex  `shouldBe` Just (PS.PsInteger 3500)
            HM.lookup "tx_metadata" ex `shouldBe` Just (PS.PsDictionary (HM.singleton "trace" (PS.PsString "req-7")))
            extractBookmarks ex        `shouldBe` ["bm-2", "bm-extra"]
            HM.lookup "db" ex          `shouldBe` Just (PS.PsString "customdb")
            HM.lookup "imp_user" ex    `shouldBe` Just (PS.PsString "alice")
          other -> expectationFailure ("Expected 1 BEGIN extra dict, got: " <> show other)

        -- Mismatched txDatabase rejected immediately before touching wire
        try @Error (withSessionStreamConfig defaultStreamOptions sess (defaultTxConfig { txDatabase = Just "otherdb" }) "RETURN 9" mempty (\_ -> pure ())) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure ("Expected WrongMessageFormat on mismatched txDatabase, got: " <> show other)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- DirectPool with defaultSessionConfig (database = Nothing) allows explicit txDatabase override
        sessNoDb <- createSession pool defaultSessionConfig
        writeIORef beginExtraRef []
        _ <- withSessionStreamConfig defaultStreamOptions sessNoDb (defaultTxConfig { txDatabase = Just "override" }) "RETURN 9 AS n" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))
        readIORef beginExtraRef >>= \case
          [ex] -> HM.lookup "db" ex `shouldBe` Just (PS.PsString "override")
          other -> expectationFailure (show other)

        -- 2b. Non-retryable BEGIN error (Unauthorized) fails immediately (1 attempt) and releases pool slot
        writeIORef beginCallsRef 0
        writeIORef beginModeRef "unauth"
        try @Error (withSessionStream defaultStreamOptions sess ReadAccess "RETURN 9" mempty (\_ -> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Security.Unauthorized" _) -> pure ()
          other -> expectationFailure ("Expected Unauthorized, got: " <> show other)
        readIORef beginCallsRef >>= (`shouldBe` 1)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 2c. Consecutive BEGIN connection drops (canRetryBegin = False) exhaust 1 stale-socket retry (2 BEGINs) and release pool slot
        writeIORef beginCallsRef 0
        writeIORef beginModeRef "drop-always"
        try @IOException (withSessionStream defaultStreamOptions sess ReadAccess "RETURN 9" mempty (\_ -> pure ())) >>= \case
          Left _ -> pure ()
          Right _ -> expectationFailure "Expected IOException on consecutive BEGIN drops"
        readIORef beginCallsRef >>= (`shouldBe` 2)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
        writeIORef beginModeRef "ok"

        -- 3. withSessionStream callback exception: discards, rolls back via tryRollback, 0 error logs, pool slot released
        writeIORef rollbackRef 0
        writeIORef eLogsRef []
        try @SomeException (withSessionStream defaultStreamOptions sess WriteAccess "RETURN 9 AS n" mempty (\_ ->
          liftIO (fail "session callback boom"))) >>= \case
            Left e -> T.isInfixOf "session callback boom" (T.pack (show e)) `shouldBe` True
            Right _ -> expectationFailure "Expected session callback boom"
        readIORef rollbackRef >>= (`shouldBe` 1)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 0)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 4. COMMIT failure rolls back via tryRollback, releases pool slot, and propagates COMMIT error
        writeIORef commitModeRef "fail"
        try @Error (withSessionStream defaultStreamOptions sess WriteAccess "RETURN 9 AS n" mempty (\rs ->
          Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))) >>= \case
            Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
            other -> expectationFailure ("Expected commit deadlock, got: " <> show other)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
        writeIORef commitModeRef "ok"

    -- 5. Routed session: BEGIN NotALeader failover, 1-shot MockClose retry, AND consecutive BEGIN drop invalidating routing table
    routeCallsRef  <- newIORef (0 :: Int)
    routerAddrRef  <- newIORef ("" :: T.Text)
    goodBeginMode  <- newIORef ("ok" :: String)
    withMockBoltServerCustom (\case
        (0x11, _) -> do
          m <- atomicModifyIORef' goodBeginMode (\cur -> if cur == "drop-once" then ("ok", "drop-once") else (cur, cur))
          case m of
            "drop-once"   -> pure MockClose
            "drop-always" -> pure MockClose
            _             -> pure (MockSend [BI.RSuccess HM.empty])
        (0x10, _) -> pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        (0x3F, _) -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 55)), BI.RSuccess HM.empty]
        (0x12, _) -> pure $ MockSend [BI.RSuccess (HM.singleton "bookmark" (PS.PsString "bm-good"))]
        _         -> pure $ MockSend [BI.RSuccess HM.empty]
      ) $ \goodPort ->
      withMockBoltServerCustom (\case
          (0x11, _) -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Cluster.NotALeader" "stale leader")]
          _         -> pure $ MockSend [BI.RSuccess HM.empty]
        ) $ \stalePort -> do
        let goodAddr  = "127.0.0.1:" <> T.pack (show goodPort)
            staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        let rHandler 0x66 = do
              rAddr <- readIORef routerAddrRef
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              let w = if n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [rAddr] [w] [w]
            rHandler _ = pure (Just (BI.RSuccess HM.empty))
        withMockBoltServer rHandler $ \rPort -> do
          writeIORef routerAddrRef ("127.0.0.1:" <> T.pack (show rPort))
          vc <- mkLoopbackConfig rPort 2000 Nothing Nothing Nothing
          let rpc = defaultRoutingPoolConfig
                { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
            -- RoutedPool with routingDb=Nothing rejects explicit txDatabase override
            try @Error (withSessionStreamConfig defaultStreamOptions sess (defaultTxConfig { txDatabase = Just "other" }) "RETURN 55" mempty (\_ -> pure ())) >>= \case
              Left (WrongMessageFormat _) -> pure ()
              other -> expectationFailure ("Expected WrongMessageFormat on routed txDatabase mismatch, got: " <> show other)

            (vals, _) <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 55 AS n" mempty $ \rs ->
              Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
            vals `shouldBe` [55]
            readIORef routeCallsRef >>= (`shouldBe` 2)
            getLastBookmarks sess >>= (`shouldBe` ["bm-good"])

            -- 1-shot stale-socket MockClose on routed BEGIN recovers without routing refresh (routeCalls stays 2)
            writeIORef goodBeginMode "drop-once"
            (vals2, _) <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 55 AS n" mempty $ \rs ->
              Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
            vals2 `shouldBe` [55]
            readIORef routeCallsRef >>= (`shouldBe` 2)

            -- Consecutive routed BEGIN drops (canRetryBegin = False) invalidate routing table & retry via PreBeginUnavailable!
            writeIORef goodBeginMode "drop-always"
            try @IOException (withSessionStream defaultStreamOptions sess WriteAccess "RETURN 55 AS n" mempty (\_ -> pure ())) >>= \case
              Left _ -> pure ()
              Right _ -> expectationFailure "Expected unwrapped IOException on consecutive routed BEGIN drops"
            -- 2 retries => initial (no extra route) + 2 refreshes = routeCalls 2 -> 4
            readIORef routeCallsRef >>= (`shouldBe` 4)

    -- 6. Routed session with refusing worker & silent timeout worker unwraps PreBeginUnavailable cleanly
    withRefusingPort $ \deadPort -> do
      rDeadCalls <- newIORef (0 :: Int)
      rDeadAddr  <- newIORef ("" :: T.Text)
      let deadWorker = "127.0.0.1:" <> T.pack (show deadPort)
          rDeadHandler 0x66 = do
            ra <- readIORef rDeadAddr
            _ <- atomicModifyIORef' rDeadCalls (\c -> (c + 1, c + 1))
            pure $ Just $ mkRoutingTableResp 300 [ra] [deadWorker] [deadWorker]
          rDeadHandler _ = pure (Just (BI.RSuccess HM.empty))
      withMockBoltServer rDeadHandler $ \rPort -> do
        writeIORef rDeadAddr ("127.0.0.1:" <> T.pack (show rPort))
        vcR <- mkLoopbackConfig rPort 200 Nothing Nothing Nothing
        let rpc1 = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 1 5_000 10_000 } }
        bracket (createRoutingPool vcR rpc1) destroyRoutingPool $ \rp -> do
          sess <- createRoutingSession rp defaultSessionConfig
          try @IOException (withSessionStream defaultStreamOptions sess ReadAccess "RETURN 1" mempty (\_ -> pure ())) >>= \case
            Left _ -> pure ()
            Right _ -> expectationFailure "Expected unwrapped IOException on routed refusing worker"
          readIORef rDeadCalls >>= (`shouldBe` 2)

    withSilentTcpServer $ \silentPort -> do
      rSilentCalls <- newIORef (0 :: Int)
      rSilentAddr  <- newIORef ("" :: T.Text)
      let silentWorker = "127.0.0.1:" <> T.pack (show silentPort)
          rSilentHandler 0x66 = do
            ra <- readIORef rSilentAddr
            _ <- atomicModifyIORef' rSilentCalls (\c -> (c + 1, c + 1))
            pure $ Just $ mkRoutingTableResp 300 [ra] [silentWorker] [silentWorker]
          rSilentHandler _ = pure (Just (BI.RSuccess HM.empty))
      withMockBoltServer rSilentHandler $ \rPort -> do
        writeIORef rSilentAddr ("127.0.0.1:" <> T.pack (show rPort))
        vcR <- mkLoopbackConfig rPort 200 Nothing Nothing Nothing
        let rpc0 = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 0 5_000 10_000 } }
        bracket (createRoutingPool vcR rpc0) destroyRoutingPool $ \rp -> do
          sess <- createRoutingSession rp defaultSessionConfig
          try @Error (withSessionStream defaultStreamOptions sess ReadAccess "RETURN 1" mempty (\_ -> pure ())) >>= \case
            Left (TimeOut _) -> pure ()
            other -> expectationFailure ("Expected unwrapped TimeOut on routed silent worker, got: " <> show other)
          readIORef rSilentCalls >>= (`shouldBe` 1)

  it "withSessionStreamOutcome handles CommitTx, RollbackTx, server RFailure/RIgnored vs wire-drop TxCommitUnconfirmed, caught PULL error, ExceptT abort, pre-checkout soFetchSize, and routed BEGIN failover" $ liftIO $ do
    commitModeRef    <- newIORef ("ok" :: String)
    beginDropOnceRef <- newIORef True
    pullFailRef      <- newIORef False
    beginRef         <- newIORef (0 :: Int)
    rollbackRef      <- newIORef (0 :: Int)
    resetRef         <- newIORef (0 :: Int)
    helloRef         <- newIORef (0 :: Int)
    telCountRef      <- newIORef (0 :: Int)
    let telHints = HM.singleton "hints" (PS.PsDictionary (HM.singleton "telemetry.enabled" (PS.PsBoolean True)))
        discardStats = HM.singleton "stats" (PS.PsDictionary (HM.singleton "nodes-created" (PS.PsInteger 3)))
        handler (0x01, _) = atomicModifyIORef' helloRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess telHints])
        handler (0x0F, _) = atomicModifyIORef' resetRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler (0x11, _) = do
          _ <- atomicModifyIORef' beginRef (\c -> (c + 1, c + 1))
          dropNow <- atomicModifyIORef' beginDropOnceRef (False,)
          if dropNow then pure MockClose else pure (MockSend [BI.RSuccess HM.empty])
        handler (0x10, _) = pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        handler (0x3F, _) = readIORef pullFailRef >>= \case
          True  -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Statement.ArithmeticError" "div0")]
          False -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 17)), BI.RSuccess (HM.singleton "has_more" (PS.PsBoolean True))]
        handler (0x2F, _) = pure $ MockSend [BI.RSuccess discardStats]
        handler (0x12, _) = readIORef commitModeRef >>= \case
          "rfai" -> pure $ MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Schema.ConstraintValidationFailed" "dup")]
          "igno" -> pure $ MockSend [BI.RIgnored]
          "drop" -> pure MockClose
          _      -> pure $ MockSend [BI.RSuccess (HM.singleton "bookmark" (PS.PsString "bm-out"))]
        handler (0x13, _) = atomicModifyIORef' rollbackRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler (0x54, _) = atomicModifyIORef' telCountRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
        handler _         = pure $ MockSend [BI.RSuccess HM.empty]
    withMockBoltServerCustom handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing Nothing Nothing
      let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        sess <- createSession pool defaultSessionConfig

        -- 0. Invalid soFetchSize rejected before checkout or BEGIN on pool & session streams
        writeIORef beginRef 0
        let expectBadOpts act = try @Error act >>= \case
              Left (WrongMessageFormat _) -> pure ()
              other -> expectationFailure ("Expected WrongMessageFormat, got: " <> show other)
        expectBadOpts (withPoolStream (StreamOptions (Just 0)) pool "RETURN 1" mempty (\_ -> pure ()))
        expectBadOpts (withPoolStream (StreamOptions (Just (-2))) pool "RETURN 1" mempty (\_ -> pure ()))
        expectBadOpts (withSessionStreamConfig (StreamOptions (Just 0)) sess defaultTxConfig "RETURN 1" mempty (\_ -> pure ()))
        expectBadOpts (withSessionStreamOutcome (StreamOptions (Just (-2))) sess defaultTxConfig "RETURN 1" mempty (\_ -> pure ((), CommitTx)))
        readIORef beginRef >>= (`shouldBe` 0)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 1. 1-shot stale BEGIN drop recovers, then RollbackTx -> TxRolledBack with DISCARD QueryStats, no bookmark/telemetry
        outRb <- withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty $ \rs -> do
          xs <- Stream.fold Fold.toList (Stream.take 1 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
          pure (xs, RollbackTx)
        case outRb of
          TxRolledBack ([17], meta) ->
            (nodesCreated <$> parsedStats meta) `shouldBe` Just 3
          other -> expectationFailure ("Expected TxRolledBack [17] with stats, got: " <> show other)
        readIORef beginRef >>= (`shouldBe` 2)
        readIORef rollbackRef >>= (`shouldBe` 1)
        getLastBookmarks sess >>= (`shouldBe` [])
        readIORef telCountRef >>= (`shouldBe` 0)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 2. CommitTx -> TxCommitted with bookmark, sends telemetry once
        outOk <- withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty $ \rs -> do
          xs <- Stream.fold Fold.toList (Stream.take 1 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
          pure (xs, CommitTx)
        case outOk of
          TxCommitted ([17], _) (Just "bm-out") -> pure ()
          other -> expectationFailure ("Expected TxCommitted [17] bm-out, got: " <> show other)
        getLastBookmarks sess >>= (`shouldBe` ["bm-out"])
        readIORef telCountRef >>= (`shouldBe` 1)

        -- 3. Explicit server RFailure on COMMIT propagates ResponseErrorFailure and keeps pooled conn healthy (no extra HELLO)
        hellosBefore <- readIORef helloRef
        writeIORef commitModeRef "rfai"
        try @Error (withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty (\rs -> do
          xs <- Stream.fold Fold.toList (Stream.take 1 (rsRecords rs))
          pure (xs, CommitTx))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Schema.ConstraintValidationFailed" _) -> pure ()
            other -> expectationFailure ("Expected ConstraintValidationFailed, got: " <> show other)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 4. Explicit server RIgnored on COMMIT propagates ResponseErrorIgnored and keeps pooled conn healthy
        writeIORef commitModeRef "igno"
        try @Error (withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty (\rs -> do
          xs <- Stream.fold Fold.toList (Stream.take 1 (rsRecords rs))
          pure (xs, CommitTx))) >>= \case
            Left ResponseErrorIgnored -> pure ()
            other -> expectationFailure ("Expected ResponseErrorIgnored, got: " <> show other)
        readIORef helloRef >>= (`shouldBe` hellosBefore)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 5. ExceptT ExitCaseAbort rolls back and releases pool slot
        writeIORef rollbackRef 0
        writeIORef commitModeRef "ok"
        abortRes <- runExceptT (withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty (\_ ->
          (throwError ("outcome-abort" :: String) :: ExceptT String IO ((), TxDecision))))
        case abortRes of
          Left "outcome-abort" -> pure ()
          other -> expectationFailure ("Expected Left outcome-abort, got: " <> show other)
        readIORef rollbackRef >>= (`shouldBe` 1)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- 5b. Caught PULL failure + CommitTx resurfaces real PULL error (NOT TxCommitUnconfirmed) and resets Failed TX cleanly
        writeIORef pullFailRef True
        writeIORef resetRef 0
        try @Error (withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty (\rs -> do
          _ <- try @Error (Stream.fold Fold.drain (rsRecords rs))
          pure ((), CommitTx))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Statement.ArithmeticError" _) -> pure ()
            other -> expectationFailure ("Expected ArithmeticError, got: " <> show other)
        readIORef resetRef >>= (`shouldBe` 1)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
        writeIORef pullFailRef False

        -- 6. Genuine wire drop on COMMIT returns TxCommitUnconfirmed, destroys defunct connection, leaves bookmark untouched
        writeIORef commitModeRef "drop"
        outUnc <- withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 17 AS n" mempty $ \rs -> do
          xs <- Stream.fold Fold.toList (Stream.take 1 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
          pure (xs, CommitTx)
        case outUnc of
          TxCommitUnconfirmed ([17], _) _ -> pure ()
          other -> expectationFailure ("Expected TxCommitUnconfirmed, got: " <> show other)
        getLastBookmarks sess >>= (`shouldBe` ["bm-out"])
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

    -- 7. Single-attempt routed withSessionStreamOutcome fails over pre-BEGIN NotALeader even with RetryConfig 0!
    routeCallsRef <- newIORef (0 :: Int)
    routerAddrRef <- newIORef ("" :: T.Text)
    bodyCallsRef  <- newIORef (0 :: Int)
    staleCallsRef <- newIORef (0 :: Int)
    withMockBoltServerCustom (\case
        (0x10, _) -> pure $ MockSend [BI.RSuccess (HM.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        (0x3F, _) -> pure $ MockSend [BI.RRecord (V.singleton (BoltInteger 88)), BI.RSuccess HM.empty]
        (0x12, _) -> pure $ MockSend [BI.RSuccess (HM.singleton "bookmark" (PS.PsString "bm-failover"))]
        _         -> pure $ MockSend [BI.RSuccess HM.empty]
      ) $ \goodPort ->
      withMockBoltServerCustom (\case
          (0x11, _) -> atomicModifyIORef' staleCallsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RFailure (BI.Failure "Neo.ClientError.Cluster.NotALeader" "demoted")])
          (0x10, _) -> atomicModifyIORef' staleCallsRef (\c -> (c + 1, ())) >> pure (MockSend [BI.RSuccess HM.empty])
          _         -> pure $ MockSend [BI.RSuccess HM.empty]
        ) $ \stalePort -> do
        let goodAddr  = "127.0.0.1:" <> T.pack (show goodPort)
            staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
            rHandler 0x66 = do
              ra <- readIORef routerAddrRef
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              let w = if n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [ra] [w] [w]
            rHandler _ = pure (Just (BI.RSuccess HM.empty))
        withMockBoltServer rHandler $ \rPort -> do
          writeIORef routerAddrRef ("127.0.0.1:" <> T.pack (show rPort))
          vcR <- mkLoopbackConfig rPort 2000 Nothing Nothing Nothing
          let rpc0 = defaultRoutingPoolConfig
                { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 0 0 0 } }
          bracket (createRoutingPool vcR rpc0) destroyRoutingPool $ \rp -> do
            -- Invalid soFetchSize on withRoutingStream fails before any worker checkout/RUN or extra ROUTE
            routesBefore <- readIORef routeCallsRef
            try @Error (withRoutingStream (StreamOptions (Just 0)) rp ReadAccess "RETURN 88" mempty (\_ -> pure ())) >>= \case
              Left (WrongMessageFormat _) -> pure ()
              other -> expectationFailure ("Expected WrongMessageFormat on routing soFetchSize=0, got: " <> show other)
            readIORef routeCallsRef >>= (`shouldBe` routesBefore)
            readIORef staleCallsRef >>= (`shouldBe` 0)

            sess <- createRoutingSession rp defaultSessionConfig
            out <- withSessionStreamOutcome defaultStreamOptions sess defaultTxConfig "RETURN 88 AS n" mempty $ \rs -> do
              atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ()))
              xs <- Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
              pure (xs, CommitTx)
            case out of
              TxCommitted ([88], _) (Just "bm-failover") -> pure ()
              other -> expectationFailure ("Expected TxCommitted [88] bm-failover, got: " <> show other)
            readIORef routeCallsRef >>= (`shouldBe` 2)
            readIORef bodyCallsRef >>= (`shouldBe` 1)
            getLastBookmarks sess >>= (`shouldBe` ["bm-failover"])
