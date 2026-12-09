module Test.Streamly.MockServer
  ( MockReply(..)
  , withMockBoltServer
  , withMockBoltServerCustom
  , withSilentTcpServer
  , withRefusingPort
  , mkLoopbackConfig
  , mkRoutingTableResp
  ) where

import           Control.Concurrent              (MVar, ThreadId, forkIO, forkIOWithUnmask,
                                                  killThread, newEmptyMVar, putMVar, readMVar,
                                                  takeMVar, tryPutMVar)
import           Control.Exception               (Exception, IOException, SomeAsyncException,
                                                  SomeException, bracket, fromException, mask_,
                                                  throwIO, try, uninterruptibleMask_)
import           Control.Monad                   (void)
import qualified Control.Monad.Catch             as MC
import qualified Data.ByteString                 as BS
import           Data.Default                    (def)
import qualified Data.HashMap.Lazy               as H
import           Data.Int                        (Int64)
import           Data.IORef                      (atomicModifyIORef', newIORef, readIORef)
import           Data.Kind                       (Type)
import           Data.PackStream                 (pack, unpack')
import           Data.PackStream.Ps              (PackStream(..), Ps(..))
import qualified Data.Text                       as T
import qualified Data.Vector                     as V
import           Data.Word                       (Word16, Word8)
import qualified Network.Socket                  as NS
import qualified Network.Socket.ByteString       as NSB
import           System.IO.Error                 (isUserError)
import qualified Validation                      as Val

import           Database.Bolty                  (Config(..), ValidatedConfig, validateConfig)
import           Database.Bolty.Connection.Pipe  (chunkMessage)
import           Database.Bolty.Logging          (QueryErrorLog, QueryLog)
import           Database.Bolty.Message.Response (QueryMeta, Response(..))
import           Database.Bolty.Notification     (Notification)


type MockServerError :: Type
newtype MockServerError = MockServerError String
  deriving stock (Show)

instance Exception MockServerError

type MockReply :: Type
data MockReply
  = MockSend ![Response]
  | MockClose

openListen :: IO NS.Socket
openListen = do
  s <- NS.socket NS.AF_INET NS.Stream NS.defaultProtocol
  NS.setSocketOption s NS.ReuseAddr 1
  NS.bind s (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
  NS.listen s 16
  pure s

recvExact :: NS.Socket -> Int -> IO (Maybe BS.ByteString)
recvExact sock total = go total []
  where
    go 0 acc = pure $ Just (BS.concat (reverse acc))
    go remBytes acc = do
      bs <- NSB.recv sock remBytes
      if BS.null bs
        then pure Nothing
        else go (remBytes - BS.length bs) (bs : acc)

recvBoltMsg :: NS.Socket -> IO (Either String (Maybe (Word8, V.Vector Ps)))
recvBoltMsg sock = readChunks []
  where
    readChunks acc = do
      mHdr <- recvExact sock 2
      case mHdr of
        Nothing -> pure $ if null acc then Right Nothing else Left "MockServer: truncated Bolt chunk header"
        Just hdr ->
          let sz = fromIntegral (BS.index hdr 0) * 256 + fromIntegral (BS.index hdr 1)
          in if sz == 0
               then
                 let payload = BS.concat (reverse acc)
                 in if BS.null payload
                      then readChunks []
                      else case unpack' payload of
                        Right (PsStructure tag fs) -> pure (Right (Just (tag, fs)))
                        Right other                -> pure (Left ("MockServer: expected PsStructure, got " <> show other))
                        Left err                   -> pure (Left ("MockServer: PackStream unpack failed: " <> T.unpack err))
               else do
                 mBody <- recvExact sock sz
                 case mBody of
                   Nothing   -> pure (Left "MockServer: truncated Bolt chunk body")
                   Just body -> readChunks (body : acc)

sendBoltResp :: NS.Socket -> Response -> IO ()
sendBoltResp sock resp = NSB.sendAll sock (chunkMessage (pack (toPs resp)))

withMockBoltServer :: (Word8 -> IO (Maybe Response)) -> (Word16 -> IO a) -> IO a
withMockBoltServer handler =
  withMockBoltServerCustom (\(tag, _) -> maybe MockClose (\r -> MockSend [r]) <$> handler tag)

withMockBoltServerCustom :: ((Word8, V.Vector Ps) -> IO MockReply) -> (Word16 -> IO a) -> IO a
withMockBoltServerCustom handler action =
  bracket openListen NS.close $ \listenSock -> do
    port <- fromIntegral <$> NS.socketPort listenSock
    clientsRef <- newIORef ([] :: [(ThreadId, MVar ())])
    serverErrsRef <- newIORef ([] :: [SomeException])
    let cleanup acceptTid = uninterruptibleMask_ $ do
          killThread acceptTid
          clients <- atomicModifyIORef' clientsRef (\cs -> ([], cs))
          mapM_ (killThread . fst) clients
          mapM_ (takeMVar . snd) clients
    res <- bracket (forkIO (acceptLoop listenSock clientsRef serverErrsRef)) cleanup $ \_ ->
      action port
    errs <- readIORef serverErrsRef
    case reverse errs of
      (e:_) -> throwIO e
      []    -> pure res
  where
    bolt54Bytes = BS.pack [0x00, 0x00, 0x04, 0x05]

    recordServerErr errsRef e
      | Just (_ :: SomeAsyncException) <- fromException e = pure ()
      | Just (ioe :: IOException) <- fromException e, not (isUserError ioe) = pure ()
      | otherwise = atomicModifyIORef' errsRef (\es -> (e : es, ()))

    acceptLoop listenSock clientsRef errsRef = do
      res <- mask_ $ do
        r <- try @SomeException (NS.accept listenSock)
        case r of
          Left _ -> pure False
          Right (clientSock, _) -> do
            doneVar <- newEmptyMVar
            tid <- forkIOWithUnmask $ \unmask -> do
              (try @SomeException (unmask (serveClient clientSock)) >>= either (recordServerErr errsRef) pure)
                `MC.finally` ((try @SomeException (NS.close clientSock) >> pure ()) `MC.finally` putMVar doneVar ())
            atomicModifyIORef' clientsRef (\cs -> ((tid, doneVar) : cs, ()))
            pure True
      if res then acceptLoop listenSock clientsRef errsRef else pure ()

    serveClient clientSock = do
      mHandshake <- recvExact clientSock 20
      case mHandshake of
        Nothing -> pure ()
        Just _  -> do
          NSB.sendAll clientSock bolt54Bytes
          msgLoop clientSock

    msgLoop clientSock = do
      eMsg <- recvBoltMsg clientSock
      case eMsg of
        Left err               -> throwIO (MockServerError err)
        Right Nothing          -> pure ()
        Right (Just (0x02, _)) -> pure ()
        Right (Just msg)       -> do
          reply <- handler msg
          case reply of
            MockClose -> pure ()
            MockSend resps -> do
              mapM_ (sendBoltResp clientSock) resps
              msgLoop clientSock

withSilentTcpServer :: (Word16 -> IO a) -> IO a
withSilentTcpServer action =
  bracket openListen NS.close $ \listenSock -> do
    port <- fromIntegral <$> NS.socketPort listenSock
    clientsRef <- newIORef ([] :: [(ThreadId, MVar ())])
    stopVar <- newEmptyMVar
    let cleanup acceptTid = uninterruptibleMask_ $ do
          void $ tryPutMVar stopVar ()
          killThread acceptTid
          clients <- atomicModifyIORef' clientsRef (\cs -> ([], cs))
          mapM_ (killThread . fst) clients
          mapM_ (takeMVar . snd) clients
    bracket (forkIO (acceptLoop listenSock clientsRef stopVar)) cleanup $ \_ ->
      action port
  where
    acceptLoop listenSock clientsRef stopVar = do
      res <- mask_ $ do
        r <- try @SomeException (NS.accept listenSock)
        case r of
          Left _ -> pure False
          Right (clientSock, _) -> do
            doneVar <- newEmptyMVar
            tid <- forkIOWithUnmask $ \unmask ->
              unmask (readMVar stopVar)
                `MC.finally` ((try @SomeException (NS.close clientSock) >> pure ()) `MC.finally` putMVar doneVar ())
            atomicModifyIORef' clientsRef (\cs -> ((tid, doneVar) : cs, ()))
            pure True
      if res then acceptLoop listenSock clientsRef stopVar else pure ()

withRefusingPort :: (Word16 -> IO a) -> IO a
withRefusingPort action =
  bracket (NS.socket NS.AF_INET NS.Stream NS.defaultProtocol) NS.close $ \s -> do
    NS.bind s (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
    p <- fromIntegral <$> NS.socketPort s
    action p

mkLoopbackConfig
  :: Word16
  -> Int
  -> Maybe (QueryLog -> QueryMeta -> IO ())
  -> Maybe (QueryErrorLog -> IO ())
  -> Maybe (Notification -> IO ())
  -> IO ValidatedConfig
mkLoopbackConfig p tout mLog mErrLog mNotif =
  case validateConfig (def
    { host                = "127.0.0.1"
    , port                = p
    , use_tls             = False
    , timeout             = tout
    , queryLogger         = mLog
    , queryErrorLogger    = mErrLog
    , notificationHandler = mNotif
    }) of
    Val.Success vc   -> pure vc
    Val.Failure errs -> fail $ "mkLoopbackConfig failed: " <> show errs

mkRoutingTableResp :: Int64 -> [T.Text] -> [T.Text] -> [T.Text] -> Response
mkRoutingTableResp ttlSecs rtrs rdrs wrts =
  let roleEntry role addrs = PsDictionary $ H.fromList
        [ ("role", PsString role)
        , ("addresses", PsList (V.fromList (map PsString addrs)))
        ]
      servers = [roleEntry "ROUTE" rtrs | not (null rtrs)]
             <> [roleEntry "READ" rdrs | not (null rdrs)]
             <> [roleEntry "WRITE" wrts | not (null wrts)]
  in RSuccess $ H.singleton "rt" $ PsDictionary $ H.fromList
       [ ("ttl", toPs ttlSecs)
       , ("db", PsString "neo4j")
       , ("servers", PsList (V.fromList servers))
       ]
