module Main where

import           Test.Sandwich

import           Control.Monad.IO.Class            (liftIO)
import           Data.Default                      (def)
import           Data.Either                       (isLeft)
import           Data.IORef                        (modifyIORef', newIORef, readIORef)
import qualified Data.HashMap.Lazy                 as H
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import qualified Validation                        as Val
import           System.Environment                (lookupEnv)

import           Database.Bolty
import           Database.Bolty.Connection         (queryIO)
import           Data.PackStream.Ps                (Ps(..))
import           Data.PackStream.Integer           (fromPSInteger)
import           Data.Int                          (Int64)
import qualified Control.Exception                 as E
import           Database.Bolty.Decode             (DecodeError(..), RowDecoder, column,
                                                    field, int64, text)
import           Database.Bolty.Streamly           (StreamOptions(..), defaultStreamOptions,
                                                    ResultStream(..),
                                                    withQueryStream, withBoltStream,
                                                    withPoolStream, withRoutingStream, withSessionStream,
                                                    decodeStreamEither, decodeChunkStreamEither,
                                                    queryStream, queryStreamP,
                                                    queryStreamAs, queryStreamPAs,
                                                    poolStream, poolStreamP, poolChunkStreamP,
                                                    poolStreamAs, poolStreamPAs, poolStreamPAsEither,
                                                    routingStream, routingStreamP,
                                                    sessionReadStream, sessionReadStreamP,
                                                    sessionWriteStream, sessionWriteStreamP,
                                                    sessionReadStreamAs, sessionWriteStreamAs,
                                                    writeBatches, writeBatchesP)
import qualified Streamly.Data.Stream              as Stream
import qualified Streamly.Data.Fold                as Fold


-- | Neo4j test config (same as bolty integration tests)
testConfig :: IO Config
testConfig = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- maybe 7687 read <$> lookupEnv "NEO4J_PORT"
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }


getConfig :: IO ValidatedConfig
getConfig = do
  cfg <- testConfig
  case validateConfig cfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc


getRoutingConfig :: IO ValidatedConfig
getRoutingConfig = do
  cfg <- testConfig
  let routingCfg = cfg { routing = Routing }
  case validateConfig routingCfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc


withConn :: (Connection -> IO a) -> IO a
withConn f = do
  cfg <- getConfig
  conn <- connect cfg
  result <- f conn
  close conn
  pure result


streamingTests :: TopSpec
streamingTests = describe "Streaming queries" $ do

  it "queryStream returns records one by one" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 5) AS n RETURN n"
      Stream.fold Fold.toList s
    length result `shouldBe` 5

  it "queryStream returns correct values" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 3) AS n RETURN n"
      Stream.fold Fold.toList s
    let values = map (\r -> asInt (V.head r)) result
    values `shouldBe` [Just 1, Just 2, Just 3]

  it "queryStream handles empty result set" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND [] AS n RETURN n"
      Stream.fold Fold.toList s
    length result `shouldBe` 0

  it "queryStream works with single row" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStream p "RETURN 42 AS answer"
      Stream.fold Fold.toList s
    length result `shouldBe` 1
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      [] -> expectationFailure "Expected 1 row"

  it "queryStreamP passes parameters" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStreamP p "RETURN $x AS val" (H.singleton "x" (PsInteger 99))
      Stream.fold Fold.toList s
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      [] -> expectationFailure "Expected 1 row"

  it "queryStreamP with list parameter" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStreamP p "UNWIND $xs AS x RETURN x"
            (H.singleton "xs" (PsList $ V.fromList [PsInteger 10, PsInteger 20, PsInteger 30]))
      Stream.fold Fold.toList s
    length result `shouldBe` 3
    let values = map (\r -> asInt (V.head r)) result
    values `shouldBe` [Just 10, Just 20, Just 30]


streamFoldTests :: TopSpec
streamFoldTests = describe "Stream fold operations" $ do

  it "fold with Fold.length counts records" $ do
    count <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 10) AS n RETURN n"
      Stream.fold Fold.length s
    count `shouldBe` 10

  it "fold with Fold.sum sums values" $ do
    total <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 5) AS n RETURN n"
      Stream.fold (Fold.lmap (\r -> maybe 0 id (asInt (V.head r) >>= fromPSInteger)) Fold.sum) s
    (total :: Int) `shouldBe` 15

  it "Stream.take limits records" $ do
    result <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 100) AS n RETURN n"
      Stream.fold Fold.toList $ Stream.take 3 s
    length result `shouldBe` 3


streamTransactionTests :: TopSpec
streamTransactionTests = describe "Streaming in transactions" $ do

  it "queryStream inside withTransaction" $ do
    result <- liftIO $ withConn $ \p ->
      withTransaction p $ \conn -> do
        s <- queryStream conn "UNWIND range(1, 5) AS n RETURN n"
        Stream.fold Fold.toList s
    length result `shouldBe` 5

  it "multiple queryStream calls in a transaction" $ do
    (r1, r2) <- liftIO $ withConn $ \p ->
      withTransaction p $ \conn -> do
        s1 <- queryStream conn "UNWIND [1,2,3] AS n RETURN n"
        res1 <- Stream.fold Fold.toList s1
        s2 <- queryStream conn "UNWIND [4,5,6] AS n RETURN n"
        res2 <- Stream.fold Fold.toList s2
        pure (res1, res2)
    length r1 `shouldBe` 3
    length r2 `shouldBe` 3

  it "queryStream with write in transaction" $ do
    liftIO $ withConn $ \p ->
      withTransaction p $ \conn -> do
        _ <- queryIO conn "CREATE (n:TestStreamTx {value: 1})"
        s <- queryStream conn "MATCH (n:TestStreamTx) RETURN n.value AS v"
        result <- Stream.fold Fold.toList s
        length result `shouldBe` 1
    -- Cleanup
    liftIO $ withConn $ \p -> queryIO p "MATCH (n:TestStreamTx) DELETE n" >> pure ()


largeResultTests :: TopSpec
largeResultTests = describe "Large result streaming" $ do

  it "streams 1000 rows without buffering all" $ do
    count <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 1000) AS n RETURN n"
      Stream.fold Fold.length s
    count `shouldBe` 1000

  it "streams 10000 rows" $ do
    count <- liftIO $ withConn $ \p -> do
      s <- queryStream p "UNWIND range(1, 10000) AS n RETURN n"
      Stream.fold Fold.length s
    count `shouldBe` 10000


-- ================================================================
-- Pool-based streaming tests
-- ================================================================

poolStreamTests :: TopSpec
poolStreamTests = describe "Pool-based streaming" $ do

  it "poolStream streams records" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      poolStream pool "UNWIND range(1, 5) AS n RETURN n"
    length result `shouldBe` 5
    liftIO $ destroyPool pool

  it "poolStreamP passes parameters" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      poolStreamP pool "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      [] -> expectationFailure "Expected 1 row"
    liftIO $ destroyPool pool

  it "poolStream works with empty result" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      poolStream pool "UNWIND [] AS n RETURN n"
    length result `shouldBe` 0
    liftIO $ destroyPool pool

  it "poolStream with fold length" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    count <- liftIO $ Stream.fold Fold.length $
      poolStream pool "UNWIND range(1, 100) AS n RETURN n"
    count `shouldBe` 100
    liftIO $ destroyPool pool


-- ================================================================
-- Routing pool streaming tests
-- ================================================================

routingStreamTests :: TopSpec
routingStreamTests = describe "Routing pool streaming" $ do

  it "routingStream ReadAccess streams records" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      routingStream rp ReadAccess "UNWIND range(1, 5) AS n RETURN n"
    length result `shouldBe` 5
    liftIO $ destroyRoutingPool rp

  it "routingStream WriteAccess creates data" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    _ <- liftIO $ Stream.fold Fold.toList $
      routingStream rp WriteAccess
        "CREATE (n:TestRoutingStream {value: 1}) RETURN n.value AS v"
    -- Verify data was created
    result <- liftIO $ Stream.fold Fold.toList $
      routingStream rp ReadAccess
        "MATCH (n:TestRoutingStream) RETURN n.value AS v"
    V.length (V.fromList result) `shouldBe` 1
    -- Cleanup
    liftIO $ withRoutingConnection rp WriteAccess $ \p ->
      queryIO p "MATCH (n:TestRoutingStream) DELETE n" >> pure ()
    liftIO $ destroyRoutingPool rp

  it "routingStreamP passes parameters" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      routingStreamP rp ReadAccess "RETURN $x AS n"
        (H.singleton "x" (PsInteger 99))
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      [] -> expectationFailure "Expected 1 row"
    liftIO $ destroyRoutingPool rp

  it "routingStream handles large results" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    count <- liftIO $ Stream.fold Fold.length $
      routingStream rp ReadAccess "UNWIND range(1, 1000) AS n RETURN n"
    count `shouldBe` 1000
    liftIO $ destroyRoutingPool rp


-- ================================================================
-- Session streaming tests
-- ================================================================

sessionStreamTests :: TopSpec
sessionStreamTests = describe "Session streaming" $ do

  it "sessionReadStream reads data" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    session <- liftIO $ createSession pool defaultSessionConfig
    result <- liftIO $ Stream.fold Fold.toList $
      sessionReadStream session "UNWIND range(1, 5) AS n RETURN n"
    length result `shouldBe` 5
    liftIO $ destroyPool pool

  it "sessionReadStreamP passes parameters" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    session <- liftIO $ createSession pool defaultSessionConfig
    result <- liftIO $ Stream.fold Fold.toList $
      sessionReadStreamP session "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      [] -> expectationFailure "Expected 1 row"
    liftIO $ destroyPool pool

  it "sessionWriteStream creates data and produces bookmark" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    session <- liftIO $ createSession pool defaultSessionConfig
    bms0 <- liftIO $ getLastBookmarks session
    bms0 `shouldBe` []
    _ <- liftIO $ Stream.fold Fold.toList $
      sessionWriteStream session
        "CREATE (n:TestSessionStream {value: 1}) RETURN n.value AS v"
    bms1 <- liftIO $ getLastBookmarks session
    length bms1 `shouldBe` 1
    -- Cleanup
    liftIO $ withConnection pool $ \p ->
      queryIO p "MATCH (n:TestSessionStream) DELETE n" >> pure ()
    liftIO $ destroyPool pool

  it "sessionWriteStreamP with parameters" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    session <- liftIO $ createSession pool defaultSessionConfig
    _ <- liftIO $ Stream.fold Fold.toList $
      sessionWriteStreamP session
        "CREATE (n:TestSessionStreamP {value: $v}) RETURN n.value AS v"
        (H.singleton "v" (PsInteger 77))
    -- Verify
    result <- liftIO $ Stream.fold Fold.toList $
      sessionReadStream session
        "MATCH (n:TestSessionStreamP) RETURN n.value AS v"
    case result of
      (row:_) -> case asInt (V.head row) of
        Just n  -> n `shouldBe` 77
        Nothing -> expectationFailure "Expected 77"
      [] -> expectationFailure "Expected 1 row"
    -- Cleanup
    liftIO $ withConnection pool $ \p ->
      queryIO p "MATCH (n:TestSessionStreamP) DELETE n" >> pure ()
    liftIO $ destroyPool pool


-- ================================================================
-- Routing session streaming tests
-- ================================================================

routingSessionStreamTests :: TopSpec
routingSessionStreamTests = describe "Routing session streaming" $ do

  it "routing sessionReadStream works" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    session <- liftIO $ createRoutingSession rp defaultSessionConfig
    result <- liftIO $ Stream.fold Fold.toList $
      sessionReadStream session "UNWIND range(1, 3) AS n RETURN n"
    length result `shouldBe` 3
    liftIO $ destroyRoutingPool rp

  it "routing sessionWriteStream produces bookmark" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    session <- liftIO $ createRoutingSession rp defaultSessionConfig
    _ <- liftIO $ Stream.fold Fold.toList $
      sessionWriteStream session
        "CREATE (n:TestRoutingSessStream {value: 1}) RETURN n.value AS v"
    bms <- liftIO $ getLastBookmarks session
    length bms `shouldBe` 1
    -- Cleanup
    liftIO $ withRoutingConnection rp WriteAccess $ \p ->
      queryIO p "MATCH (n:TestRoutingSessStream) DELETE n" >> pure ()
    liftIO $ destroyRoutingPool rp


-- ================================================================
-- Streaming decode tests
-- ================================================================

streamingDecodeTests :: TopSpec
streamingDecodeTests = describe "Streaming decode" $ do

  it "queryStreamAs decodes RETURN 1 AS n with column 0 int64" $ do
    result <- liftIO $ withConn $ \conn -> do
      s <- queryStreamAs (column 0 int64) conn "RETURN 1 AS n"
      Stream.fold Fold.toList s
    result `shouldBe` [1 :: Int64]

  it "queryStreamPAs decodes with parameters" $ do
    result <- liftIO $ withConn $ \conn -> do
      s <- queryStreamPAs (column 0 int64) conn "RETURN $x AS n"
            (H.singleton "x" (PsInteger 42))
      Stream.fold Fold.toList s
    result `shouldBe` [42 :: Int64]

  it "queryStreamAs with field name lookup" $ do
    result <- liftIO $ withConn $ \conn -> do
      s <- queryStreamAs (field "name" text) conn "RETURN 'hello' AS name"
      Stream.fold Fold.toList s
    result `shouldBe` [T.pack "hello"]

  it "queryStreamAs with multi-column Applicative decoder" $ do
    let decoder = (,) <$> field "a" text <*> field "b" int64
    result <- liftIO $ withConn $ \conn -> do
      s <- queryStreamAs decoder conn "UNWIND [{a: 'x', b: 1}, {a: 'y', b: 2}] AS row RETURN row.a AS a, row.b AS b"
      Stream.fold Fold.toList s
    result `shouldBe` [(T.pack "x", 1), (T.pack "y", 2)]

  it "queryStreamAs throws DecodeError on type mismatch" $ do
    result <- liftIO $ E.try @DecodeError $ withConn $ \conn -> do
      s <- queryStreamAs (column 0 int64) conn "RETURN 'not_a_number' AS n"
      Stream.fold Fold.toList s
    case result of
      Left (TypeMismatch _ _) -> pure ()
      Left err -> expectationFailure $ "Expected TypeMismatch, got: " <> show err
      Right _ -> expectationFailure "Expected DecodeError"

  it "poolStreamAs decodes through pool" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    result <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "RETURN 99 AS n"
    result `shouldBe` [99 :: Int64]
    liftIO $ destroyPool pool

  it "sessionReadStreamAs decodes through session" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    session <- liftIO $ createSession pool defaultSessionConfig
    result <- liftIO $ Stream.fold Fold.toList $
      sessionReadStreamAs (column 0 int64) session "RETURN 7 AS n"
    result `shouldBe` [7 :: Int64]
    liftIO $ destroyPool pool


-- ================================================================
-- Stream cleanup, early-stop, error-rollback, and STRING_32 tests
-- ================================================================

streamCleanupAuditTests :: TopSpec
streamCleanupAuditTests = describe "Stream cleanup & audit regressions" $ do

  it "early Stream.take on poolStream does not poison a 1-connection NeverPing pool" $ do
    cfg <- liftIO getConfig
    let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
    pool <- liftIO $ createPool cfg pc
    first3 <- liftIO $ Stream.fold Fold.toList $
      Stream.take 3 $ poolStream pool "UNWIND range(1, 5000) AS n RETURN n"
    length first3 `shouldBe` 3
    -- Next query on the same 1-connection pool must succeed cleanly
    nextRes <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "RETURN 777 AS n"
    nextRes `shouldBe` [777 :: Int64]
    liftIO $ destroyPool pool

  it "DecodeError mid-stream on poolStreamAs does not poison a 1-connection NeverPing pool" $ do
    cfg <- liftIO getConfig
    let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
    pool <- liftIO $ createPool cfg pc
    errRes <- liftIO $ E.try @DecodeError $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "UNWIND [1, 'boom', 3] AS n RETURN n"
    case errRes of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other
    -- Pool must remain healthy for subsequent queries
    nextRes <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "RETURN 888 AS n"
    nextRes `shouldBe` [888 :: Int64]
    liftIO $ destroyPool pool

  it "sessionWriteStreamAs rolls back (does NOT commit) when DecodeError occurs mid-stream" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    liftIO $ withConnection pool $ \p ->
      queryIO p "MATCH (n:TestStreamRollbackOnErr) DELETE n" >> pure ()
    session <- liftIO $ createSession pool defaultSessionConfig
    errRes <- liftIO $ E.try @DecodeError $ Stream.fold Fold.toList $
      sessionWriteStreamAs (column 0 int64) session
        "CREATE (n:TestStreamRollbackOnErr {v: 1}) WITH n UNWIND [1, 'bad'] AS x RETURN x"
    case errRes of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other
    -- Node must NOT have been committed
    cnt <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "MATCH (n:TestStreamRollbackOnErr) RETURN count(n) AS c"
    cnt `shouldBe` [0 :: Int64]
    liftIO $ destroyPool pool

  it "sessionWriteStream rolls back (does NOT commit) when stopped early with Stream.take" $ do
    cfg <- liftIO getConfig
    let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
    pool <- liftIO $ createPool cfg pc
    liftIO $ withConnection pool $ \p ->
      queryIO p "MATCH (n:TestStreamRollbackOnTake) DELETE n" >> pure ()
    session <- liftIO $ createSession pool defaultSessionConfig
    partial <- liftIO $ Stream.fold Fold.toList $
      Stream.take 1 $ sessionWriteStream session
        "CREATE (n:TestStreamRollbackOnTake {v: 1}) WITH n UNWIND range(1, 50) AS x RETURN x"
    length partial `shouldBe` 1
    -- Early-aborted write stream must roll back and leave pool healthy
    cnt <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "MATCH (n:TestStreamRollbackOnTake) RETURN count(n) AS c"
    cnt `shouldBe` [0 :: Int64]
    liftIO $ destroyPool pool

  it "poolStreamPAs streams STRING_32 (> 65,536 bytes) parameters and results" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    let big = T.replicate 80000 "z"
    res <- liftIO $ Stream.fold Fold.toList $
      poolStreamPAs (column 0 text) pool "RETURN $s AS s" (H.singleton "s" (PsString big))
    res `shouldBe` [big]
    liftIO $ destroyPool pool


-- ================================================================
-- Advanced streaming capabilities (headers/meta, DISCARD reuse,
-- per-query fetchSize, Either decoding, Bolt 4+ qid interleaving,
-- queryLogger, writeBatches)
-- ================================================================

advancedStreamingTests :: TopSpec
advancedStreamingTests = describe "Advanced streaming capabilities" $ do

  it "withPoolStream exposes rsFields, returns QueryMeta, and fires queryLogger" $ do
    logsRef <- liftIO $ newIORef ([] :: [(QueryLog, QueryMeta)])
    rawCfg <- liftIO testConfig
    let cfgWithLog = rawCfg { queryLogger = Just (\ql qm -> modifyIORef' logsRef ((ql, qm) :)) }
    vc <- liftIO $ case validateConfig cfgWithLog of
      Val.Failure errs -> fail $ "Config invalid: " <> show errs
      Val.Success c    -> pure c
    pool <- liftIO $ createPool vc defaultPoolConfig
    ((cols, vals), meta) <- liftIO $
      withPoolStream defaultStreamOptions pool "UNWIND [10, 20, 30] AS n RETURN n, n * 2 AS doubled" H.empty $ \rs -> do
        rows <- Stream.fold Fold.toList $
          decodeStreamEither ((,) <$> field "n" int64 <*> field "doubled" int64) (rsFields rs) (rsRecords rs)
        pure (rsFields rs, rows)
    cols `shouldBe` V.fromList ["n", "doubled"]
    vals `shouldBe` [Right (10, 20), Right (20, 40), Right (30, 60)]
    type_ meta `shouldBe` "r"
    logs <- liftIO $ readIORef logsRef
    length logs `shouldBe` 1
    case logs of
      [(ql, _)] -> qlRowCount ql `shouldBe` 3
      _         -> expectationFailure "Expected exactly 1 QueryLog entry"
    liftIO $ destroyPool pool

  it "early Stream.take sends DISCARD and reuses the exact same pooled connection" $ do
    logsRef <- liftIO $ newIORef ([] :: [QueryLog])
    rawCfg <- liftIO testConfig
    let cfgWithLog = rawCfg { queryLogger = Just (\ql _ -> modifyIORef' logsRef (ql :)) }
    vc <- liftIO $ case validateConfig cfgWithLog of
      Val.Failure errs -> fail $ "Config invalid: " <> show errs
      Val.Success c    -> pure c
    let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
    pool <- liftIO $ createPool vc pc
    -- Record the connection ID before the early-stopped stream
    connIdBefore <- liftIO $ withConnection pool (pure . connectionId)
    -- Stream 500 rows in batches of 20, stop after 5 rows (server still has_more = true)
    (taken, _meta) <- liftIO $
      withPoolStream defaultStreamOptions{ soFetchSize = Just 20 } pool
        "UNWIND range(1, 500) AS n RETURN n" H.empty $ \rs ->
          Stream.fold Fold.toList $ Stream.take 5 (rsRecords rs)
    length taken `shouldBe` 5
    -- Connection ID after must be identical (DISCARD kept the socket alive and reusable)
    connIdAfter <- liftIO $ withConnection pool (pure . connectionId)
    connIdAfter `shouldBe` connIdBefore
    -- queryLogger must have fired on DISCARD completion too
    logs <- liftIO $ readIORef logsRef
    length logs `shouldBe` 1
    -- Same connection reuse check for unbracketed poolStream with Stream.take
    taken2 <- liftIO $ Stream.fold Fold.toList $
      Stream.take 3 $ poolChunkStreamP defaultStreamOptions{ soFetchSize = Just 10 } pool
        "UNWIND range(1, 500) AS n RETURN n" H.empty
    length taken2 `shouldBe` 3
    connIdAfter2 <- liftIO $ withConnection pool (pure . connectionId)
    connIdAfter2 `shouldBe` connIdBefore
    liftIO $ destroyPool pool

  it "soFetchSize controls PULL batch sizes and rejects invalid values" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    chunks <- liftIO $ Stream.fold Fold.toList $
      poolChunkStreamP defaultStreamOptions{ soFetchSize = Just 17 } pool
        "UNWIND range(1, 50) AS n RETURN n" H.empty
    map V.length chunks `shouldBe` [17, 17, 16]
    badRes <- liftIO $ E.try @Error $
      withPoolStream defaultStreamOptions{ soFetchSize = Just 0 } pool "RETURN 1" H.empty $ \rs ->
        Stream.fold Fold.length (rsRecords rs)
    case badRes of
      Left (WrongMessageFormat _) -> pure ()
      other -> expectationFailure $ "Expected WrongMessageFormat for fetchSize=0, got: " <> show other
    liftIO $ destroyPool pool

  it "poolStreamPAsEither yields Left on malformed rows without aborting the stream" $ do
    cfg <- liftIO getConfig
    let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
    pool <- liftIO $ createPool cfg pc
    res <- liftIO $ Stream.fold Fold.toList $
      poolStreamPAsEither (field "x" int64) pool "UNWIND [1, 'not_an_int', 3] AS x RETURN x" H.empty
    length res `shouldBe` 3
    case res of
      [Right 1, Left err, Right 3] -> isLeft (Left err :: Either DecodeError Int64) `shouldBe` True
      other -> expectationFailure $ "Unexpected Either stream results: " <> show other
    -- Pool remains healthy
    ok <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "RETURN 42 AS n"
    ok `shouldBe` [42 :: Int64]
    liftIO $ destroyPool pool

  it "withBoltStream supports interleaved secondary BoltM queries per chunk via Bolt 4+ qid" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    enriched <- liftIO $ withReadTransaction' pool $ \conn -> runBolt conn $ do
      (vals, _meta) <- withBoltStream defaultStreamOptions{ soFetchSize = Just 5 }
        "UNWIND range(1, 25) AS n RETURN n" H.empty $ \rs ->
          Stream.fold (Fold.foldlM' (\acc chunk -> do
            let ids = [ PsInteger (fromIntegral n) | Right n <- V.toList chunk ]
            sub <- queryWith (field "y" int64) "UNWIND $ids AS x RETURN x * 10 AS y"
                     (H.singleton "ids" (PsList (V.fromList ids)))
            case sub of
              Left err -> liftIO $ E.throwIO err
              Right ys -> pure (acc <> V.toList ys)
            ) (pure []))
            (decodeChunkStreamEither (field "n" int64) (rsFields rs) (rsChunks rs))
      pure vals
    enriched `shouldBe` [10, 20 .. 250 :: Int64]
    liftIO $ destroyPool pool

  it "withBoltStream supports interleaved secondary BoltM queries per row and early stop inside a transaction" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    (perRow, afterEarlyStop) <- liftIO $ withTransaction' pool $ \conn -> runBolt conn $ do
      -- Per-row secondary query on the same connection
      (rowVals, _) <- withBoltStream defaultStreamOptions{ soFetchSize = Just 4 }
        "UNWIND range(1, 12) AS n RETURN n" H.empty $ \rs ->
          Stream.fold (Fold.foldlM' (\acc rec -> case rec of
            Left err -> liftIO $ E.throwIO err
            Right n  -> do
              sub <- queryWith (field "s" int64) "RETURN $x + 100 AS s"
                       (H.singleton "x" (PsInteger (fromIntegral n)))
              case sub of
                Left err -> liftIO $ E.throwIO err
                Right ys -> pure (acc <> V.toList ys)
            ) (pure []))
            (decodeStreamEither (field "n" int64) (rsFields rs) (rsRecords rs))
      -- Early stop inside tx must DISCARD cursor cleanly so subsequent queries & COMMIT succeed
      (first7, _) <- withBoltStream defaultStreamOptions{ soFetchSize = Just 5 }
        "UNWIND range(1, 100) AS n RETURN n" H.empty $ \rs ->
          Stream.fold Fold.toList $ Stream.take 7 (rsRecords rs)
      followUp <- queryWith (field "ok" int64) "RETURN $cnt AS ok"
                    (H.singleton "cnt" (PsInteger (fromIntegral (length first7))))
      pure (rowVals, followUp)
    perRow `shouldBe` [101 .. 112 :: Int64]
    afterEarlyStop `shouldBe` Right (V.singleton (7 :: Int64))
    liftIO $ destroyPool pool

  it "withSessionStream returns QueryMeta, updates bookmarks, and rolls back on exception" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    liftIO $ withConnection pool $ \c ->
      queryIO c "MATCH (n:TestWithSessionStream) DELETE n" >> pure ()
    session <- liftIO $ createSession pool defaultSessionConfig
    (rows, meta) <- liftIO $
      withSessionStream defaultStreamOptions session WriteAccess
        "CREATE (n:TestWithSessionStream {v: 1}) RETURN n.v AS v" H.empty $ \rs ->
          Stream.fold Fold.toList (decodeStreamEither (field "v" int64) (rsFields rs) (rsRecords rs))
    rows `shouldBe` [Right 1]
    fmap nodesCreated (parsedStats meta) `shouldBe` Just 1
    bms <- liftIO $ getLastBookmarks session
    null bms `shouldBe` False
    -- Exception inside callback must roll back
    errRes <- liftIO $ E.try @E.ErrorCall $
      withSessionStream defaultStreamOptions session WriteAccess
        "CREATE (n:TestWithSessionStream {v: 2}) RETURN n.v AS v" H.empty $ \_ ->
          E.throwIO (E.ErrorCall "abort session stream")
    case errRes of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected callback exception to propagate"
    cnt <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool "MATCH (n:TestWithSessionStream) RETURN count(n) AS c"
    cnt `shouldBe` [1 :: Int64]
    liftIO $ withConnection pool $ \c ->
      queryIO c "MATCH (n:TestWithSessionStream) DELETE n" >> pure ()
    liftIO $ destroyPool pool

  it "writeBatches and writeBatchesP ingest a stream in fixed-size UNWIND batches" $ do
    cfg <- liftIO getConfig
    pool <- liftIO $ createPool cfg defaultPoolConfig
    liftIO $ withConnection pool $ \c ->
      queryIO c "MATCH (n:TestWriteBatch) DELETE n" >> pure ()
    written <- liftIO $ withTransaction' pool $ \conn ->
      writeBatchesP 30 conn
        "UNWIND $batch AS v CREATE (:TestWriteBatch {v: v, tag: $tag})"
        "batch"
        (H.singleton "tag" (PsString "bulk"))
        (Stream.fromList [PsInteger (fromIntegral n) | n <- [1 :: Int .. 125]])
    written `shouldBe` 125
    cnt <- liftIO $ Stream.fold Fold.toList $
      poolStreamAs (column 0 int64) pool
        "MATCH (n:TestWriteBatch {tag: 'bulk'}) RETURN count(n) AS c"
    cnt `shouldBe` [125 :: Int64]
    -- Invalid batch size rejected
    badRes <- liftIO $ E.try @Error $ withConnection pool $ \conn ->
      writeBatches 0 conn "UNWIND $batch AS x RETURN x" "batch" (Stream.fromList [PsInteger 1])
    case badRes of
      Left (WrongMessageFormat _) -> pure ()
      other -> expectationFailure $ "Expected WrongMessageFormat for batchSize=0, got: " <> show other
    liftIO $ withConnection pool $ \c ->
      queryIO c "MATCH (n:TestWriteBatch) DELETE n" >> pure ()
    liftIO $ destroyPool pool

  it "withQueryStream cleanly discards when callback never consumes the stream" $ do
    (cols, meta, okAfter) <- liftIO $ withConn $ \conn -> do
      (fs, qm) <- withQueryStream defaultStreamOptions{ soFetchSize = Just 10 } conn
                    "UNWIND range(1, 50) AS x RETURN x, x + 1 AS y" H.empty $ \rs ->
                      pure (rsFields rs)
      after <- runBolt conn $ queryWith (field "n" int64) "RETURN 99 AS n" H.empty
      pure (fs, qm, after)
    cols `shouldBe` V.fromList ["x", "y"]
    type_ meta `shouldBe` "r"
    okAfter `shouldBe` Right (V.singleton (99 :: Int64))

  it "withRoutingStream forwards ReadAccess mode and returns QueryMeta" $ do
    cfg <- liftIO getRoutingConfig
    rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
    ((cols, vals), meta) <- liftIO $
      withRoutingStream defaultStreamOptions{ soFetchSize = Just 5 } rp ReadAccess
        "UNWIND range(1, 12) AS n RETURN n" H.empty $ \rs -> do
          xs <- Stream.fold Fold.toList (decodeStreamEither (field "n" int64) (rsFields rs) (rsRecords rs))
          pure (rsFields rs, xs)
    cols `shouldBe` V.fromList ["n"]
    vals `shouldBe` map Right [1 .. 12 :: Int64]
    type_ meta `shouldBe` "r"
    -- Verify ReadAccess is enforced on auto-commit RUN (write must be rejected by Neo4j)
    writeErr <- liftIO $ E.try @Error $
      withRoutingStream defaultStreamOptions rp ReadAccess
        "CREATE (:ShouldFailReadOnly) RETURN 1" H.empty $ \rs ->
          Stream.fold Fold.length (rsRecords rs)
    case writeErr of
      Left (ResponseErrorFailure _ _) -> pure ()
      other -> expectationFailure $ "Expected ReadAccess write rejection, got: " <> show other
    liftIO $ destroyRoutingPool rp


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  streamingTests
  streamFoldTests
  streamTransactionTests
  largeResultTests
  poolStreamTests
  routingStreamTests
  sessionStreamTests
  routingSessionStreamTests
  streamingDecodeTests
  streamCleanupAuditTests
  advancedStreamingTests
