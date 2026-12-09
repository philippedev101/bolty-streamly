module Test.Streamly.RoutingSessionSpec
  ( routingAndSessionWireTests
  ) where

import           Test.Sandwich                   hiding ((:>), Failure)

import           Control.Exception               (IOException, SomeException, bracket, try)
import           Control.Monad.IO.Class          (liftIO)
import           Data.Int                        (Int64)
import           Data.IORef                      (atomicModifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.HashMap.Lazy               as H
import qualified Data.PackStream.Ps              as PS
import qualified Data.Text                       as T
import qualified Data.Vector                     as V
import qualified Streamly.Data.Fold              as Fold
import qualified Streamly.Data.Stream            as Stream

import           Database.Bolty                  (AccessMode(..), Bolt(..), BoltM, DecodeError(..),
                                                  Error(..), PoolConfig(..), PoolCounters(..),
                                                  QueryErrorLog(..), RoutingPoolConfig(..),
                                                  SessionConfig(..), ValidationStrategy(..), close,
                                                  connect, createPool, createRoutingPool,
                                                  createRoutingSession, createSession,
                                                  defaultPoolConfig, defaultRoutingPoolConfig,
                                                  defaultSessionConfig, destroyPool,
                                                  destroyRoutingPool, field, getLastBookmarks,
                                                  int64, poolCounters, retryConfig, runBolt)
import           Database.Bolty.Message.Response (Failure(..), Response(..))
import           Database.Bolty.Pool             (RetryConfig(..))
import           Database.Bolty.Streamly

import           Test.Streamly.MockServer        (MockReply(..), mkLoopbackConfig,
                                                  mkRoutingTableResp, withMockBoltServer,
                                                  withMockBoltServerCustom, withRefusingPort,
                                                  withSilentTcpServer)


routingAndSessionWireTests :: TopSpec
routingAndSessionWireTests = describe "Routing rpRoutingDb, invalidation & Session pre-BEGIN retry (mock TCP)" $ do
  it "withRoutingStream & routingStream* forward rpRoutingDb + mode, handle non-happy RUNDb frames, and invalidate only on routing errors" $ liftIO $ do
    runExtraRef   <- newIORef (Nothing :: Maybe (H.HashMap T.Text PS.Ps))
    failAtRef     <- newIORef ("none" :: String)
    routeCallsRef <- newIORef (0 :: Int)
    routerAddrRef <- newIORef ("" :: T.Text)
    let notLeader = RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "demoted")
        wHandler (0x10, fs) = do
          case fs V.!? 2 of
            Just (PS.PsDictionary ex) -> writeIORef runExtraRef (Just ex)
            _                         -> pure ()
          readIORef failAtRef >>= \case
            "run"           -> pure $ MockSend [notLeader]
            "run-syntax"    -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad syntax")]
            "run-ignored"   -> pure $ MockSend [RIgnored]
            "run-malformed" -> pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsInteger 999))]
            "run-record"    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1))]
            "run-drop"      -> pure MockClose
            _               -> pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        wHandler (0x3F, _) = readIORef failAtRef >>= \case
          "pull"    -> pure $ MockSend [notLeader]
          "discard" -> pure $ MockSend [RRecord (V.singleton (BoltInteger 42)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
          _         -> pure $ MockSend [RRecord (V.singleton (BoltInteger 42)), RSuccess H.empty]
        wHandler (0x2F, _) = readIORef failAtRef >>= \case
          "discard" -> pure $ MockSend [notLeader]
          _         -> pure $ MockSend [RSuccess H.empty]
        wHandler (0x12, _) = readIORef failAtRef >>= \case
          "commit" -> pure $ MockSend [notLeader]
          _        -> pure $ MockSend [RSuccess (H.singleton "bookmark" (PS.PsString "bm-r"))]
        wHandler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom wHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      let rHandler 0x66 = do
            rAddr <- readIORef routerAddrRef
            _ <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
            pure $ Just $ mkRoutingTableResp 300 [rAddr] [wAddr] [wAddr]
          rHandler _ = pure (Just (RSuccess H.empty))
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
              H.lookup "db" ex   `shouldBe` Just (PS.PsString "analytics")
              H.lookup "mode" ex `shouldBe` Just (PS.PsString "r")
            Nothing -> expectationFailure "Expected RUN extra dict"

          -- Unbracketed routingStreamPAs also forwards db="analytics"
          writeIORef runExtraRef Nothing
          vals2 <- Stream.fold Fold.toList (routingStreamPAs (field "n" int64) rp ReadAccess "RETURN 42 AS n" mempty)
          vals2 `shouldBe` [42]
          readIORef runExtraRef >>= \case
            Just ex -> H.lookup "db" ex `shouldBe` Just (PS.PsString "analytics")
            Nothing -> expectationFailure "Expected RUN extra dict on routingStreamPAs"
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
          sess <- createRoutingSession rp defaultSessionConfig
          writeIORef failAtRef "commit"
          try @Error (withSessionStream defaultStreamOptions sess WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 42 AS n" mempty (\rs -> Stream.fold Fold.toList (rsRecords rs))
          readIORef routeCallsRef >>= (`shouldBe` 5)

          -- 5. Unbracketed routingStreamPAs invalidates cached routing table on RUN & PULL routing errors (5 -> 6 -> 7)
          writeIORef failAtRef "run"
          try @Error (Stream.fold Fold.toList (routingStreamPAs (field "n" int64) rp WriteAccess "CREATE ()" mempty)) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          _ <- Stream.fold Fold.toList (routingStreamPAs (field "n" int64) rp WriteAccess "RETURN 42 AS n" mempty)
          readIORef routeCallsRef >>= (`shouldBe` 6)

          writeIORef failAtRef "pull"
          try @Error (Stream.fold Fold.toList (routingStreamPAs (field "n" int64) rp WriteAccess "RETURN 42 AS n" mempty)) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef failAtRef "none"
          vals3 <- Stream.fold Fold.toList (routingStreamPAs (field "n" int64) rp WriteAccess "RETURN 42 AS n" mempty)
          vals3 `shouldBe` [42]
          readIORef routeCallsRef >>= (`shouldBe` 7)

  it "withSessionStream & session*Stream* handle pre-BEGIN retries, DB/mode forwarding, bookmarks, acquire RUN errors, unwind, and routed failover" $ liftIO $ do
    beginModeRef    <- newIORef ("drop-once" :: String)
    beginCallsRef   <- newIORef (0 :: Int)
    beginExtraRef   <- newIORef ([] :: [H.HashMap T.Text PS.Ps])
    runFailRef      <- newIORef False
    commitModeRef   <- newIORef ("ok" :: String)
    commitCountRef  <- newIORef (0 :: Int)
    rollbackRef     <- newIORef (0 :: Int)
    resetsRef       <- newIORef (0 :: Int)
    telCountRef     <- newIORef (0 :: Int)
    eLogsRef        <- newIORef ([] :: [QueryErrorLog])
    pullBadRowRef   <- newIORef False
    let telHints = H.singleton "hints" (PS.PsDictionary (H.singleton "telemetry.enabled" (PS.PsBoolean True)))
        extractBookmarks ex = case H.lookup "bookmarks" ex of
          Just (PS.PsList vs) -> [t | PS.PsString t <- V.toList vs]
          _                   -> []
        directHandler (0x01, _) = pure $ MockSend [RSuccess telHints]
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
            "transient-once" -> pure $ MockSend [RFailure (Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting")]
            "unauth"         -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Security.Unauthorized" "denied")]
            _                -> pure $ MockSend [RSuccess H.empty]
        directHandler (0x10, _) = do
          rf <- readIORef runFailRef
          if rf
            then pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad run")]
            else pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        directHandler (0x3F, _) = do
          bad <- readIORef pullBadRowRef
          if bad
            then pure $ MockSend [RRecord (V.singleton (BoltString "bad-int")), RSuccess H.empty]
            else pure $ MockSend [RRecord (V.singleton (BoltInteger 9)), RSuccess (H.singleton "has_more" (PS.PsBoolean True))]
        directHandler (0x2F, _) = pure $ MockSend [RSuccess H.empty]
        directHandler (0x12, _) = readIORef commitModeRef >>= \case
          "fail" -> pure $ MockSend [RFailure (Failure "Neo.TransientError.Transaction.DeadlockDetected" "commit deadlock")]
          _ -> do
            n <- atomicModifyIORef' commitCountRef (\c -> (c + 1, c + 1))
            pure $ MockSend [RSuccess (H.singleton "bookmark" (PS.PsString ("bm-" <> T.pack (show n))))]
        directHandler (0x0F, _) = atomicModifyIORef' resetsRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        directHandler (0x13, _) = atomicModifyIORef' rollbackRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        directHandler (0x54, _) = atomicModifyIORef' telCountRef (\c -> (c + 1, ())) >> pure (MockSend [RSuccess H.empty])
        directHandler _         = pure $ MockSend [RSuccess H.empty]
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
          (ex1:_) -> H.lookup "db" ex1 `shouldBe` Just (PS.PsString "customdb")
          []      -> expectationFailure "Expected BEGIN extra dict"

        -- 2. DirectPool sRetry retries transient BEGIN DatabaseUnavailable, forwards ["bm-1"], and does NOT resend TELEMETRY
        writeIORef beginExtraRef []
        writeIORef beginModeRef "transient-once"
        _ <- withSessionStream defaultStreamOptions sess WriteAccess "RETURN 9 AS n" mempty (\rs -> Stream.fold Fold.toList (Stream.take 1 (rsRecords rs)))
        readIORef beginExtraRef >>= (\exs -> map extractBookmarks exs `shouldBe` [["bm-1"], ["bm-1"]])
        getLastBookmarks sess >>= (`shouldBe` ["bm-2"])
        readIORef telCountRef >>= (`shouldBe` 1)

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

        -- 5. Unbracketed acquire RUN-failure cleanup on poolStream and sessionWriteStream (releases slot & resets Failed tx)
        writeIORef runFailRef True
        writeIORef resetsRef 0
        try @Error (Stream.fold Fold.toList (poolStream pool "BAD_POOL_RUN")) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure ("Expected SyntaxError on poolStream RUN, got: " <> show other)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        writeIORef resetsRef 0
        try @Error (Stream.fold Fold.toList (sessionWriteStream sess "BAD_SESS_RUN")) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure ("Expected SyntaxError on sessionWriteStream RUN, got: " <> show other)
        readIORef resetsRef >>= (`shouldBe` 1)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)
        writeIORef runFailRef False

        -- 6. Unbracketed sessionWriteStreamAs & poolStreamPAs: DecodeError rolls back / releases pool slot cleanly
        writeIORef rollbackRef 0
        writeIORef eLogsRef []
        writeIORef pullBadRowRef True
        try @DecodeError (Stream.fold Fold.toList (sessionWriteStreamAs (field "n" int64) sess "RETURN 'bad-int' AS n")) >>= \case
          Left (TypeMismatch _ _) -> pure ()
          other -> expectationFailure ("Expected TypeMismatch on sessionWriteStreamAs, got: " <> show other)
        readIORef rollbackRef >>= (`shouldBe` 1)
        readIORef eLogsRef >>= (\es -> length es `shouldBe` 0)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        try @DecodeError (Stream.fold Fold.toList (poolStreamPAs (field "n" int64) pool "RETURN 'bad-int' AS n" mempty)) >>= \case
          Left (TypeMismatch _ _) -> pure ()
          other -> expectationFailure ("Expected TypeMismatch on poolStreamPAs, got: " <> show other)
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

    -- 7. Unbracketed sessionWriteStreamAs, sessionReadStreamPAs (mode="r"), poolChunkStreamP, and BoltM polymorphism at runtime
    readModeRef <- newIORef (Nothing :: Maybe PS.Ps)
    withMockBoltServerCustom (\case
        (0x11, fs) -> do
          case fs V.!? 0 of
            Just (PS.PsDictionary m) -> writeIORef readModeRef (H.lookup "mode" m)
            _                        -> pure ()
          pure $ MockSend [RSuccess H.empty]
        (0x10, _) -> pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        (0x3F, _) -> pure $ MockSend [RRecord (V.singleton (BoltInteger 11)), RSuccess H.empty]
        (0x12, _) -> pure $ MockSend [RSuccess (H.singleton "bookmark" (PS.PsString "bm-full"))]
        _         -> pure $ MockSend [RSuccess H.empty]
      ) $ \fullPort -> do
      vcFull <- mkLoopbackConfig fullPort 2000 Nothing Nothing Nothing
      bracket (createPool vcFull (defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing })) destroyPool $ \pool -> do
        sess <- createSession pool defaultSessionConfig
        vals <- Stream.fold Fold.toList (sessionWriteStreamAs (field "n" int64) sess "CREATE () RETURN 11 AS n")
        vals `shouldBe` [11]
        getLastBookmarks sess >>= (`shouldBe` ["bm-full"])

        rVals <- Stream.fold Fold.toList (sessionReadStreamPAs (field "n" int64) sess "RETURN 11 AS n" mempty)
        rVals `shouldBe` [11]
        readIORef readModeRef >>= (`shouldBe` Just (PS.PsString "r"))

        chunks <- Stream.fold Fold.toList (poolChunkStreamP (StreamOptions (Just 1)) pool "RETURN 11 AS n" mempty)
        map V.length chunks `shouldBe` [1]

        -- Exercise Stream BoltM (Eff '[Bolty, IOE]) polymorphism at runtime
        bracket (connect vcFull) close $ \conn -> do
          let boltMAction :: BoltM [Int64]
              boltMAction = Stream.fold Fold.toList (poolStreamAs (field "n" int64) pool "RETURN 11 AS n")
          runBolt conn boltMAction >>= (`shouldBe` [11])
        poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

    -- 8. Routed session: BEGIN NotALeader failover, 1-shot MockClose retry, AND consecutive BEGIN drop invalidating routing table
    routeCallsRef  <- newIORef (0 :: Int)
    routerAddrRef  <- newIORef ("" :: T.Text)
    goodBeginMode  <- newIORef ("ok" :: String)
    withMockBoltServerCustom (\case
        (0x11, _) -> do
          m <- atomicModifyIORef' goodBeginMode (\cur -> if cur == "drop-once" then ("ok", "drop-once") else (cur, cur))
          case m of
            "drop-once"   -> pure MockClose
            "drop-always" -> pure MockClose
            _             -> pure (MockSend [RSuccess H.empty])
        (0x10, _) -> pure $ MockSend [RSuccess (H.singleton "fields" (PS.PsList (V.singleton (PS.PsString "n"))))]
        (0x3F, _) -> pure $ MockSend [RRecord (V.singleton (BoltInteger 55)), RSuccess H.empty]
        (0x12, _) -> pure $ MockSend [RSuccess (H.singleton "bookmark" (PS.PsString "bm-good"))]
        _         -> pure $ MockSend [RSuccess H.empty]
      ) $ \goodPort ->
      withMockBoltServerCustom (\case
          (0x11, _) -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "stale leader")]
          _         -> pure $ MockSend [RSuccess H.empty]
        ) $ \stalePort -> do
        let goodAddr  = "127.0.0.1:" <> T.pack (show goodPort)
            staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        let rHandler 0x66 = do
              rAddr <- readIORef routerAddrRef
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              let w = if n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [rAddr] [w] [w]
            rHandler _ = pure (Just (RSuccess H.empty))
        withMockBoltServer rHandler $ \rPort -> do
          writeIORef routerAddrRef ("127.0.0.1:" <> T.pack (show rPort))
          vc <- mkLoopbackConfig rPort 2000 Nothing Nothing Nothing
          let rpc = defaultRoutingPoolConfig
                { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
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

    -- 9. Routed session with refusing worker & silent timeout worker unwraps PreBeginUnavailable cleanly
    withRefusingPort $ \deadPort -> do
      rDeadCalls <- newIORef (0 :: Int)
      rDeadAddr  <- newIORef ("" :: T.Text)
      let deadWorker = "127.0.0.1:" <> T.pack (show deadPort)
          rDeadHandler 0x66 = do
            ra <- readIORef rDeadAddr
            _ <- atomicModifyIORef' rDeadCalls (\c -> (c + 1, c + 1))
            pure $ Just $ mkRoutingTableResp 300 [ra] [deadWorker] [deadWorker]
          rDeadHandler _ = pure (Just (RSuccess H.empty))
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
          rSilentHandler _ = pure (Just (RSuccess H.empty))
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
