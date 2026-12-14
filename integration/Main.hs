module Main (main) where

import           Test.Sandwich                  hiding ((:>))

import           Control.Exception              (SomeException, bracket, finally, try)
import           Control.Monad                  (void)
import           Control.Monad.IO.Class         (liftIO)
import           Data.Default                   (def)
import qualified Data.HashMap.Strict            as HM
import           Data.Int                       (Int64)
import           Data.IORef                     (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.Maybe                     (fromMaybe)
import qualified Data.PackStream.Ps             as PS
import qualified Data.Text                      as T
import qualified Data.Vector                    as V
import           Data.Word                      (Word16)
import           Effectful                      (Eff, runEff, (:>))
import qualified Effectful.State.Static.Local   as EState
import qualified Streamly.Data.Fold             as Fold
import qualified Streamly.Data.Stream           as Stream
import           System.Environment             (lookupEnv)
import           Text.Read                      (readMaybe)
import qualified Validation                     as Val

import           Database.Bolty                 (AccessMode(..), BoltPool, Bolty, Config(..),
                                                 Connection, DecodeError(..), Error(..),
                                                 Notification(..), PoolConfig(..), PoolCounters(..),
                                                 QueryErrorLog(..), QueryLog(..), QueryMeta(..),
                                                 QueryStats(..), Routing(..), RoutingPool,
                                                 RoutingPoolConfig(..), Scheme(..),
                                                 SessionConfig(..), TxConfig(..), TxDecision(..),
                                                 TxOutcome(..), ValidatedConfig, close, connect,
                                                 createPool, createRoutingPool,
                                                 createRoutingSession, createSession,
                                                 defaultPoolConfig, defaultRoutingPoolConfig,
                                                 defaultSessionConfig, defaultTxConfig, destroyPool,
                                                 destroyRoutingPool, field, getLastBookmarks, int64,
                                                 poolCounters, queryOneWith, runBolt, runBolty,
                                                 validateConfig, withBoltTransaction)
import qualified Database.Bolty.Internal        as BI
import           Database.Bolty.Streamly


-- ---------------------------------------------------------------------------
-- Harness helpers (bracketed, zero leaks, multi-version Neo4j)
-- ---------------------------------------------------------------------------

lookupPort :: String -> Word16 -> IO Word16
lookupPort var defPort = fromMaybe defPort . (>>= readMaybe) <$> lookupEnv var

mkNeo4jConfig :: String -> Word16 -> IO Config
mkNeo4jConfig portVar defPort = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- lookupPort portVar defPort
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

neo4j5Config :: IO Config
neo4j5Config = mkNeo4jConfig "NEO4J_PORT" 7687

neo4j2026Config :: IO Config
neo4j2026Config = mkNeo4jConfig "NEO4J_2026_PORT" 7690

neo4j44Config :: IO Config
neo4j44Config = mkNeo4jConfig "NEO4J_44_PORT" 7688

mustValidate :: Config -> IO ValidatedConfig
mustValidate cfg = case validateConfig cfg of
  Val.Failure errs -> fail $ "Config invalid: " <> show errs
  Val.Success vc   -> pure vc

withConn :: IO Config -> (Connection -> IO a) -> IO a
withConn mkCfg action = do
  vc <- mkCfg >>= mustValidate
  bracket (connect vc) close action

withPool :: IO Config -> PoolConfig -> (BoltPool -> IO a) -> IO a
withPool mkCfg pc action = do
  vc <- mkCfg >>= mustValidate
  bracket (createPool vc pc) destroyPool action

withRoutingPool :: IO Config -> RoutingPoolConfig -> (RoutingPool -> IO a) -> IO a
withRoutingPool mkCfg rpc action = do
  cfg <- mkCfg
  vc <- mustValidate cfg { routing = Routing }
  bracket (createRoutingPool vc rpc) destroyRoutingPool action

withCleanLabel :: IO Config -> T.Text -> (T.Text -> IO a) -> IO a
withCleanLabel mkCfg lbl action = do
  let cleanup = withConn mkCfg (\c -> void $ BI.queryIO c ("MATCH (n:" <> lbl <> ") DETACH DELETE n"))
  cleanup
  action lbl `finally` cleanup


-- ---------------------------------------------------------------------------
-- Version-parameterized streaming suite (Neo4j 5.26, 2026, 4.4)
-- ---------------------------------------------------------------------------

versionStreamingSuite :: String -> IO Config -> TopSpec
versionStreamingSuite label mkCfg = describe (label <> " - Core streaming") $ do
  it "streams rows, multi-batch chunks, parameters, early DISCARD, compiled MissingField, and DecodeError cleanup" $ liftIO $ do
    withConn mkCfg $ \conn -> do
      -- Parameterized withQueryStream
      (r2, _) <- withQueryStream defaultStreamOptions conn
        "UNWIND range(1, $max) AS n RETURN n" (HM.singleton "max" (PS.PsInteger 10)) $ \rs ->
          Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
      r2 `shouldBe` [1 .. 10]

      -- withQueryStream multi-batch chunks + QueryMeta
      ((chunkCount, total), meta) <- withQueryStream (StreamOptions (Just 7)) conn
        "UNWIND range(1, 25) AS n RETURN n" mempty $ \rs -> do
          rsFields rs `shouldBe` V.singleton "n"
          chunks <- Stream.fold Fold.toList (rsChunks rs)
          pure (length chunks, sum (map V.length chunks))
      chunkCount `shouldBe` 4
      total `shouldBe` 25
      (meta.t_last >= 0) `shouldBe` True

      -- Early Stream.take sends DISCARD so conn remains usable immediately
      (taken, _meta2) <- withQueryStream (StreamOptions (Just 5)) conn
        "UNWIND range(1, 200) AS n RETURN n" mempty $ \rs ->
          Stream.fold Fold.toList (Stream.take 3 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
      taken `shouldBe` [1, 2, 3]

      -- Zero-row query with typo in column name fails fast with MissingField and discards cleanly
      try @DecodeError (withQueryStream defaultStreamOptions conn
        "UNWIND [] AS n RETURN n" mempty (\rs ->
          Stream.fold Fold.toList (decodeStream (field "typo" int64) (rsFields rs) (rsRecords rs)))) >>= \case
            Left (MissingField "typo") -> pure ()
            other -> expectationFailure ("Expected MissingField, got: " <> show other)

      -- Mid-stream TypeMismatch (fetchSize=2 leaves has_more=True so DISCARD genuinely fires)
      try @DecodeError (withQueryStream (StreamOptions (Just 2)) conn
        "UNWIND [1, 'oops', 3, 4, 5] AS x RETURN x" mempty (\rs ->
          Stream.fold Fold.toList (decodeStream (field "x" int64) (rsFields rs) (rsRecords rs)))) >>= \case
            Left (TypeMismatch _ _) -> pure ()
            other -> expectationFailure ("Expected TypeMismatch, got: " <> show other)

      -- Follow-up query proves connection stayed healthy after DecodeError DISCARD
      (rAfter, _) <- withQueryStream defaultStreamOptions conn "RETURN 99 AS ok" mempty $ \rs ->
        Stream.fold Fold.toList (decodeStream (field "ok" int64) (rsFields rs) (rsRecords rs))
      rAfter `shouldBe` [99]

  it "withBoltStream works inside pure (Bolty :> es, State Int :> es) without IOE and interleaves secondary queries via qid" $ liftIO $ do
    withConn mkCfg $ \conn -> do
      let work :: (Bolty :> es, EState.State Int :> es) => Eff es ([(Int64, Int64)], QueryMeta)
          work = withBoltTransaction $
            withBoltStream (StreamOptions (Just 2)) "UNWIND [1, 2, 3, 4] AS n RETURN n" mempty $ \rs ->
              Stream.fold
                (Fold.foldlM' (\acc x -> do
                  EState.modify @Int (+ 1)
                  eDouble <- queryOneWith (field "d" int64) "RETURN $x * 2 AS d" (HM.singleton "x" (PS.toPs x))
                  let d = either (const (-1)) id eDouble
                  pure (acc <> [(x, d)])) (pure []))
                (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
      ((pairs, _meta), counted) <- runEff . EState.runState (0 :: Int) . runBolty conn $ work
      pairs `shouldBe` [(1, 2), (2, 4), (3, 6), (4, 8)]
      counted `shouldBe` 4

  it "writeBatches, writeBatchesP, writeBoltBatches, and writeBoltBatchesP ingest streams in batches and reject batchSize <= 0" $ liftIO $ do
    withCleanLabel mkCfg "StreamlyBatchLive" $ \lbl ->
      withConn mkCfg $ \conn -> do
        try @Error (writeBatches 0 conn "RETURN 1" "batch" Stream.nil) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)

        n <- writeBatchesP 3 conn
               ("UNWIND $batch AS x CREATE (:" <> lbl <> " {v: x, tag: $tag})")
               "batch"
               (HM.singleton "tag" (PS.PsString "ok"))
               (Stream.fromList (map PS.toPs ([1 .. 7] :: [Int64])))
        n `shouldBe` 7

        let boltIngest :: (Bolty :> es, EState.State Int :> es) => Eff es Int
            boltIngest = withBoltTransaction $ do
              a <- writeBoltBatches 2 ("UNWIND $batch AS x CREATE (:" <> lbl <> " {v: x, tag: 'eff'})") "batch"
                     (Stream.fromList (map PS.toPs ([8, 9, 10] :: [Int64])))
              EState.modify @Int (+ a)
              b <- writeBoltBatchesP 2 ("UNWIND $batch AS x CREATE (:" <> lbl <> " {v: x, tag: $tag})") "batch"
                     (HM.singleton "tag" (PS.PsString "eff"))
                     (Stream.fromList (map PS.toPs ([11, 12] :: [Int64])))
              EState.modify @Int (+ b)
              pure (a + b)
        (nEff, counted) <- runEff . EState.runState (0 :: Int) . runBolty conn $ boltIngest
        nEff `shouldBe` 5
        counted `shouldBe` 5

        cnt <- runBolt conn $
          queryOneWith (field "c" int64) ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c") mempty
        cnt `shouldBe` Right 12

  it "pool and direct-session streaming (including TxConfig, TxOutcome, bookmarks, early DISCARD commit, rollback, and tolerant Either decode)" $ liftIO $ do
    -- Pool streaming & pool counters
    withPool mkCfg (defaultPoolConfig { maxConnections = 2 }) $ \pool -> do
      (xs, _) <- withPoolStream (StreamOptions (Just 4)) pool "UNWIND range(1, 10) AS n RETURN n" mempty $ \rs ->
        Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
      xs `shouldBe` [1 .. 10]
      (ys, _) <- withPoolStream (StreamOptions (Just 3)) pool "UNWIND range(1, 100) AS n RETURN n" mempty $ \rs ->
        Stream.fold Fold.toList (Stream.take 2 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
      ys `shouldBe` [1, 2]
      poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

      -- Tolerant decodeStreamEither on pool stream
      (mixed, _) <- withPoolStream defaultStreamOptions pool "UNWIND [1, 'bad', 3] AS x RETURN x" mempty $ \rs ->
        case decodeStreamEither (field "x" int64) (rsFields rs) (rsRecords rs) of
          Left err -> fail (show err)
          Right s  -> Stream.fold Fold.toList s
      case mixed of
        [Right 1, Left (_, TypeMismatch _ _), Right 3] -> pure ()
        other -> expectationFailure ("Unexpected decodeStreamEither result: " <> show other)

      -- Direct session streaming: write with fetchSize=1 + take 2 (real DISCARD before COMMIT) -> bookmark -> read
      withCleanLabel mkCfg "StreamlyDirectSessLive" $ \lbl -> do
        sess <- createSession pool defaultSessionConfig
        (created, meta) <- withSessionStreamConfig (StreamOptions (Just 1)) sess
          (defaultTxConfig { txMode = WriteAccess, txMetadata = HM.singleton "op" (PS.PsString "stream-test") })
          ("UNWIND [1, 2, 3] AS n CREATE (:" <> lbl <> " {v: n}) RETURN n") mempty $ \rs ->
            Stream.fold Fold.toList (Stream.take 2 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
        created `shouldBe` [1, 2]
        case parsedStats meta of
          Just qs -> nodesCreated qs `shouldBe` 3
          Nothing -> expectationFailure "Expected QueryStats on CREATE"
        bms <- getLastBookmarks sess
        length bms `shouldBe` 1

        (readBack, _) <- withSessionStream defaultStreamOptions sess ReadAccess
          ("MATCH (n:" <> lbl <> ") RETURN n.v AS v ORDER BY v") mempty $ \rs ->
            Stream.fold Fold.toList (decodeStream (field "v" int64) (rsFields rs) (rsRecords rs))
        readBack `shouldBe` [1, 2, 3]

        -- Explicit RollbackTx via withSessionStreamOutcome leaves 0 nodes persisted
        withCleanLabel mkCfg "StreamlySessOutcomeRb" $ \rbLbl -> do
          outRb <- withSessionStreamOutcome (StreamOptions (Just 1)) sess defaultTxConfig
            ("UNWIND [1, 2, 3] AS n CREATE (:" <> rbLbl <> " {v: n}) RETURN n") mempty $ \rs -> do
              takenRows <- Stream.fold Fold.toList (Stream.take 2 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
              pure (takenRows, RollbackTx)
          case outRb of
            TxRolledBack ([1, 2], _) -> pure ()
            other -> expectationFailure ("Expected TxRolledBack [1, 2], got: " <> show other)
          (rbCount, _) <- withSessionStream defaultStreamOptions sess ReadAccess
            ("MATCH (n:" <> rbLbl <> ") RETURN count(n) AS c") mempty $ \rs ->
              Stream.fold Fold.toList (decodeStream (field "c" int64) (rsFields rs) (rsRecords rs))
          rbCount `shouldBe` [0]
          poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)

        -- Exception inside withSessionStream callback rolls back cleanly (0 nodes persisted)
        withCleanLabel mkCfg "StreamlySessRollbackLive" $ \rbLbl -> do
          try @SomeException (withSessionStream (StreamOptions (Just 1)) sess WriteAccess
            ("UNWIND [1, 2, 3] AS n CREATE (:" <> rbLbl <> " {v: n}) RETURN n") mempty $ \rs -> do
              _ <- Stream.fold Fold.toList (Stream.take 1 (rsRecords rs))
              fail "intentional rollback") >>= \case
                Left _ -> pure ()
                Right _ -> expectationFailure "Expected callback failure"
          (rbCount, _) <- withSessionStream defaultStreamOptions sess ReadAccess
            ("MATCH (n:" <> rbLbl <> ") RETURN count(n) AS c") mempty $ \rs ->
              Stream.fold Fold.toList (decodeStream (field "c" int64) (rsFields rs) (rsRecords rs))
          rbCount `shouldBe` [0]
          poolCounters pool >>= (\c -> pcActive c `shouldBe` 0)


-- ---------------------------------------------------------------------------
-- Routing & Observability suites (Neo4j 5.26 LTS on port 7687)
-- ---------------------------------------------------------------------------

routingSuite :: TopSpec
routingSuite = describe "Neo4j 5.26 LTS - Routing & routed session streaming" $ do
  it "withRoutingStream enforces AccessMode and createRoutingSession chains bookmarks and validates DB" $ liftIO $ do
    withRoutingPool neo4j5Config defaultRoutingPoolConfig $ \rp -> do
      (rVals, _) <- withRoutingStream defaultStreamOptions rp ReadAccess "UNWIND [10, 20] AS n RETURN n" mempty $ \rs ->
        Stream.fold Fold.toList (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs))
      rVals `shouldBe` [10, 20]

      withCleanLabel neo4j5Config "StreamlyReadReject" $ \lbl -> do
        try @Error (withRoutingStream defaultStreamOptions rp ReadAccess ("CREATE (:" <> lbl <> ") RETURN 1 AS n") mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
          Left (ResponseErrorFailure code _)
            | T.isInfixOf "AccessMode" code || T.isInfixOf "Forbidden" code -> pure ()
          other -> expectationFailure ("Expected AccessMode error on read-only withRoutingStream, got: " <> show other)
        cnt <- withConn neo4j5Config (\c -> runBolt c $ queryOneWith (field "c" int64) ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c") mempty)
        cnt `shouldBe` Right 0

      withCleanLabel neo4j5Config "StreamlyRoutingSessLive" $ \lbl -> do
        sess <- createRoutingSession rp defaultSessionConfig
        -- fetchSize = 1 with Stream.take 2 forces real DISCARD before COMMIT on routed session
        (created, meta) <- withSessionStream (StreamOptions (Just 1)) sess WriteAccess
          ("UNWIND [1, 2, 3] AS n CREATE (:" <> lbl <> " {v: n}) RETURN n") mempty $ \rs ->
            Stream.fold Fold.toList (Stream.take 2 (decodeStream (field "n" int64) (rsFields rs) (rsRecords rs)))
        created `shouldBe` [1, 2]
        case parsedStats meta of
          Just qs -> nodesCreated qs `shouldBe` 3
          Nothing -> expectationFailure "Expected QueryStats on CREATE"
        bms <- getLastBookmarks sess
        length bms `shouldBe` 1

        (readBack, _) <- withSessionStream defaultStreamOptions sess ReadAccess
          ("MATCH (n:" <> lbl <> ") RETURN n.v AS v ORDER BY v") mempty $ \rs ->
            Stream.fold Fold.toList (decodeStream (field "v" int64) (rsFields rs) (rsRecords rs))
        readBack `shouldBe` [1, 2, 3]

        try @Error (createRoutingSession rp (defaultSessionConfig { database = Just "nonexistent_db" })) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          Left other -> expectationFailure ("Expected WrongMessageFormat on DB mismatch, got: " <> show other)
          Right _    -> expectationFailure "Expected WrongMessageFormat on DB mismatch"


observabilitySuite :: TopSpec
observabilitySuite = describe "Neo4j 5.26 - Streaming observability (queryLogger, queryErrorLogger, notifications)" $ do
  it "fires queryLogger on completion and DISCARD, notifications on cartesian product, and queryErrorLogger on RUN / PULL / writeBatches failures" $ liftIO $ do
    qLogsRef  <- newIORef ([] :: [QueryLog])
    eLogsRef  <- newIORef ([] :: [QueryErrorLog])
    notifsRef <- newIORef ([] :: [Notification])
    baseCfg   <- neo4j5Config
    let obsCfg = pure baseCfg
          { queryLogger         = Just (\ql _ -> atomicModifyIORef' qLogsRef (\xs -> (xs <> [ql], ())))
          , queryErrorLogger    = Just (\qel -> atomicModifyIORef' eLogsRef (\xs -> (xs <> [qel], ())))
          , notificationHandler = Just (\n -> atomicModifyIORef' notifsRef (\xs -> (xs <> [n], ())))
          }
    withConn obsCfg $ \conn -> do
      -- 1. Completion queryLogger
      _ <- withQueryStream (StreamOptions (Just 2)) conn "UNWIND range(1, 5) AS n RETURN n" mempty $ \rs ->
        Stream.fold Fold.drain (rsRecords rs)
      readIORef qLogsRef >>= \case
        [ql] -> do
          qlCypher ql `shouldBe` "UNWIND range(1, 5) AS n RETURN n"
          qlRowCount ql `shouldBe` 5
        other -> expectationFailure ("Expected 1 QueryLog, got: " <> show (length other))

      -- 2. Early DISCARD queryLogger
      writeIORef qLogsRef []
      _ <- withQueryStream (StreamOptions (Just 2)) conn "UNWIND range(1, 50) AS n RETURN n" mempty $ \rs ->
        Stream.fold Fold.toList (Stream.take 2 (rsRecords rs))
      readIORef qLogsRef >>= \case
        [ql] -> qlRowCount ql `shouldBe` 2
        other -> expectationFailure ("Expected 1 DISCARD QueryLog, got: " <> show (length other))

      -- 3. Notification handler on Cartesian product
      _ <- withQueryStream defaultStreamOptions conn "MATCH (a), (b) RETURN count(*) AS c" mempty $ \rs ->
        Stream.fold Fold.drain (rsRecords rs)
      notifs <- readIORef notifsRef
      any (T.isInfixOf "CartesianProduct" . nCode) notifs `shouldBe` True

      -- 4. queryErrorLogger on RUN syntax failure
      writeIORef eLogsRef []
      try @Error (withQueryStream defaultStreamOptions conn "INVALID CYPHER SYNTAX" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
        Left (ResponseErrorFailure code _) | T.isInfixOf "SyntaxError" code -> pure ()
        other -> expectationFailure ("Expected SyntaxError, got: " <> show other)
      readIORef eLogsRef >>= \case
        [qel] -> do
          qelCypher qel `shouldBe` "INVALID CYPHER SYNTAX"
          T.isInfixOf "SyntaxError" (T.pack (show (qelError qel))) `shouldBe` True
        other -> expectationFailure ("Expected 1 RUN error log, got: " <> show (length other))

      -- 5. queryErrorLogger on mid-PULL arithmetic error (1 / 0)
      writeIORef eLogsRef []
      try @Error (withQueryStream (StreamOptions (Just 1)) conn "UNWIND [1, 0] AS x RETURN 1 / x AS r" mempty (\rs -> Stream.fold Fold.drain (rsRecords rs))) >>= \case
        Left (ResponseErrorFailure code _) | T.isInfixOf "ArithmeticError" code -> pure ()
        other -> expectationFailure ("Expected ArithmeticError, got: " <> show other)
      readIORef eLogsRef >>= \case
        [qel] -> do
          qelCypher qel `shouldBe` "UNWIND [1, 0] AS x RETURN 1 / x AS r"
          T.isInfixOf "ArithmeticError" (T.pack (show (qelError qel))) `shouldBe` True
        other -> expectationFailure ("Expected 1 PULL error log, got: " <> show (length other))

      -- 6. queryErrorLogger on writeBatches failure
      writeIORef eLogsRef []
      try @Error (writeBatches 2 conn "INVALID BATCH CYPHER $batch" "batch" (Stream.fromList [PS.PsInteger 1])) >>= \case
        Left (ResponseErrorFailure code _) | T.isInfixOf "SyntaxError" code -> pure ()
        other -> expectationFailure ("Expected SyntaxError on writeBatches, got: " <> show other)
      readIORef eLogsRef >>= \case
        [qel] -> do
          qelCypher qel `shouldBe` "INVALID BATCH CYPHER $batch"
          T.isInfixOf "SyntaxError" (T.pack (show (qelError qel))) `shouldBe` True
        other -> expectationFailure ("Expected 1 writeBatches error log, got: " <> show (length other))


spec :: TopSpec
spec = do
  versionStreamingSuite "Neo4j 5.26 LTS" neo4j5Config
  versionStreamingSuite "Neo4j 2026 CalVer" neo4j2026Config
  versionStreamingSuite "Neo4j 4.4" neo4j44Config
  routingSuite
  observabilitySuite

main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions spec
