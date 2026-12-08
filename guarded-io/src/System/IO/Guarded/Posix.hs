-- | ガードの上の、ノンブロッキングの read / write / accept / connect。
--
-- どの操作も「試す → EAGAIN なら待つ → やり直す」を 'withReadReady' / 'withWriteReady' に任せる。
module System.IO.Guarded.Posix
    ( -- * 操作
      guardRead
    , guardWrite
    , guardRecv
    , guardSendAll
    , guardAccept
    , guardConnectFinish

      -- * fd の用意(試作とテスト用)
    , socketPair
    , listenLoopback
    , connectLoopbackStart
    , closeFd
    , fdValid

      -- * 生の fd のノンブロッキング操作(互換層のテスト用)
    , rawRecv
    , rawSend
    ) where

import Control.Exception
import qualified Data.ByteString as B
import qualified Data.ByteString.Internal as BI
import qualified Data.ByteString.Unsafe as BU
import Data.Word
import Foreign.C.Error
import Foreign.C.Types
import Foreign.Marshal.Alloc
import Foreign.Marshal.Array
import Foreign.Ptr
import Foreign.Storable
import System.Posix.Types (Fd (..))

import System.IO.Guarded.Core

foreign import ccall unsafe "hs_guarded_read"
    c_read :: CInt -> Ptr Word8 -> CSize -> IO CLong

foreign import ccall unsafe "hs_guarded_write"
    c_write :: CInt -> Ptr Word8 -> CSize -> IO CLong

foreign import ccall unsafe "hs_guarded_accept"
    c_accept :: CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_close"
    c_close :: CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_fd_valid"
    c_fd_valid :: CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_socketpair"
    c_socketpair :: Ptr CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_listen_loopback"
    c_listen_loopback :: Ptr Word16 -> CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_connect_loopback"
    c_connect_loopback :: Word16 -> IO CInt

foreign import ccall unsafe "hs_guarded_connect_finish"
    c_connect_finish :: CInt -> IO CInt

-- | 「負の errno」の戻り値を、Nothing(EAGAIN)/ 例外 / 値 に分ける。EINTR はやり直す。
classify :: (Integral r) => String -> IO r -> IO (Maybe r)
classify name act = do
    r <- act
    if r >= 0
        then return (Just r)
        else do
            let e = Errno (fromIntegral (negate r))
            if e == eAGAIN || e == eWOULDBLOCK
                then return Nothing
                else
                    if e == eINTR
                        then classify name act
                        else throwIO (errnoToIOError name e Nothing Nothing)

orThrow :: (Integral r) => String -> IO r -> IO r
orThrow name act = do
    r <- act
    if r >= 0
        then return r
        else throwIO (errnoToIOError name (Errno (fromIntegral (negate r))) Nothing Nothing)

-- | 最大 n バイト読む。0 は EOF。
guardRead :: Guard -> Ptr Word8 -> Int -> IO Int
guardRead g buf n =
    withReadReady g $ \(Fd fd) ->
        fmap fromIntegral <$> classify "guardRead" (c_read fd buf (fromIntegral n))

-- | 最大 n バイト書く。書けたバイト数を返す。
guardWrite :: Guard -> Ptr Word8 -> Int -> IO Int
guardWrite g buf n =
    withWriteReady g $ \(Fd fd) ->
        fmap fromIntegral <$> classify "guardWrite" (c_write fd buf (fromIntegral n))

-- | 最大 n バイト読む。空は EOF。
guardRecv :: Guard -> Int -> IO B.ByteString
guardRecv g n = BI.createAndTrim n $ \p -> guardRead g p n

-- | すべて書き切る。途中で待ちを何度かはさむことがある。
guardSendAll :: Guard -> B.ByteString -> IO ()
guardSendAll g bs
    | B.null bs = return ()
    | otherwise = do
        k <- BU.unsafeUseAsCStringLen bs $ \(p, len) -> guardWrite g (castPtr p) len
        guardSendAll g (B.drop k bs)

-- | 接続を 1 つ受け取る。返る fd はノンブロッキング。
guardAccept :: Guard -> IO Fd
guardAccept g =
    withReadReady g $ \(Fd fd) -> fmap Fd <$> classify "guardAccept" (c_accept fd)

-- | 'connectLoopbackStart' で始めた接続の完了を待つ。
guardConnectFinish :: Guard -> IO ()
guardConnectFinish g =
    withWriteReady g $ \(Fd fd) -> fmap (const ()) <$> classify "guardConnectFinish" (c_connect_finish fd)

-- | ノンブロッキングの UNIX ドメインのソケット対。
socketPair :: IO (Fd, Fd)
socketPair = allocaArray 2 $ \p -> do
    _ <- orThrow "socketPair" (c_socketpair p)
    a <- peekElemOff p 0
    b <- peekElemOff p 1
    return (Fd a, Fd b)

-- | 127.0.0.1 の空きポートで listen する。
listenLoopback :: Int -> IO (Fd, Word16)
listenLoopback backlog = alloca $ \pp -> do
    fd <- orThrow "listenLoopback" (c_listen_loopback pp (fromIntegral backlog))
    port <- peek pp
    return (Fd fd, port)

-- | 127.0.0.1 へのノンブロッキングの connect を始める。
connectLoopbackStart :: Word16 -> IO Fd
connectLoopbackStart port = Fd <$> orThrow "connectLoopbackStart" (c_connect_loopback port)

-- | ガードを作らなかった fd を閉じる。
closeFd :: Fd -> IO ()
closeFd (Fd fd) = () <$ c_close fd

-- | fd 番号が開いているか。
fdValid :: Fd -> IO Bool
fdValid (Fd fd) = (/= 0) <$> c_fd_valid fd

-- | 生の fd から最大 n バイト読む。EAGAIN なら Nothing。空は EOF。
rawRecv :: Fd -> Int -> IO (Maybe B.ByteString)
rawRecv (Fd fd) n = allocaBytes n $ \p -> do
    r <- classify "rawRecv" (c_read fd p (fromIntegral n))
    case r of
        Nothing -> return Nothing
        Just k -> Just <$> B.packCStringLen (castPtr p, fromIntegral k)

-- | 生の fd に書く。EAGAIN なら Nothing。書けたバイト数を返す。
rawSend :: Fd -> B.ByteString -> IO (Maybe Int)
rawSend (Fd fd) bs = BU.unsafeUseAsCStringLen bs $ \(p, len) ->
    fmap fromIntegral <$> classify "rawSend" (c_write fd (castPtr p) (fromIntegral len))
