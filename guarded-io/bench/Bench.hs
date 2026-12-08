-- | 待ちの往復の速さを比べる。socketpair の両端で 1 バイトを往復させる。
--
--   bench MODE PAIRS ROUNDS    MODE = mio | compat | guard
--
-- どの方式も「ノンブロッキングで試す → EAGAIN なら待つ → やり直す」で、
-- 往復 1 回につき、両端で 1 回ずつ読み待ちが起きる。
module Main (main) where

import Control.Concurrent hiding (threadWaitRead, threadWaitWrite)
import Control.Monad
import qualified Data.ByteString as B
import qualified Data.ByteString.Char8 as BC
import qualified GHC.Conc as Mio
import GHC.Clock (getMonotonicTimeNSec)
import System.Environment
import System.Posix.Types (Fd)
import Text.Printf

import System.IO.Guarded
import qualified System.IO.Guarded.Compat as C

data Ops = Ops
    { opRecv :: IO B.ByteString
    , opSend :: B.ByteString -> IO ()
    , opClose :: IO ()
    }

-- 受信バッファは 2048 バイト。3272 バイトを超える確保は、RTS の大域ロックを取るので、
-- 複数の capability で測ると、そこが律速になってしまう。
rawOps :: (Fd -> IO ()) -> (Fd -> IO ()) -> ((Fd -> IO ()) -> Fd -> IO ()) -> Fd -> IO Ops
rawOps waitR waitW closeWith fd = return (Ops recv send (closeWith closeFd fd))
  where
    recv = rawRecv fd 2048 >>= maybe (waitR fd >> recv) return
    send bs = rawSend fd bs >>= maybe (waitW fd >> send bs) (const (return ()))

guardOps :: Fd -> IO Ops
guardOps fd = do
    g <- newGuard fd
    return (Ops (guardRecv g 2048) (guardSendAll g) (closeGuard g))

main :: IO ()
main = do
    args <- getArgs
    case args of
        ["duplex", mode, ps, rs] -> duplex mode (read ps) (read rs)
        _ -> pingpong args

mkOps :: String -> Fd -> IO Ops
mkOps mode = case mode of
    "mio" -> rawOps Mio.threadWaitRead Mio.threadWaitWrite Mio.closeFdWith
    "compat" -> rawOps C.threadWaitRead C.threadWaitWrite C.closeFdWith
    "guard" -> guardOps
    _ -> error "mode: mio | compat | guard"

-- | 1 つのソケットを、読むスレッドと書くスレッドが同時に使う(UDP サーバーの受信と送信の形)。
--
--   bench duplex MODE PAIRS MESSAGES
--
-- 端 a: 書くスレッドが 16 バイトを流し続け、別のスレッドが同じ a から読み続ける。
-- 端 b: 1 本のスレッドが、読んだものをそのまま書き戻す。
-- 待ちはほとんど起きない。「待たずに成功する経路」の重さを測る。
duplex :: String -> Int -> Int -> IO ()
duplex mode pairs msgs = do
    let msg = BC.pack "0123456789abcdef"
        total = msgs * B.length msg
        recvN ops n = when (n > 0) $ do
            bs <- opRecv ops
            when (B.null bs) (error "eof")
            recvN ops (n - B.length bs)
    conns <- replicateM pairs $ do
        (a, b) <- socketPair
        (,) <$> mkOps mode a <*> mkOps mode b
    start <- newEmptyMVar
    dones <- forM conns $ \(ca, cb) -> do
        _ <- forkIO $ forever (opRecv cb >>= opSend cb)
        _ <- forkIO $ readMVar start >> replicateM_ msgs (opSend ca msg)
        d <- newEmptyMVar
        _ <- forkIO $ readMVar start >> recvN ca total >> putMVar d ()
        return d
    threadDelay 100000
    t0 <- getMonotonicTimeNSec
    putMVar start ()
    mapM_ takeMVar dones
    t1 <- getMonotonicTimeNSec
    let secs = fromIntegral (t1 - t0) / 1e9 :: Double
    n <- getNumCapabilities
    printf "duplex %s %d %d %.0f\n" mode n pairs (fromIntegral (pairs * msgs) / secs)

pingpong :: [String] -> IO ()
pingpong args = do
    let (mode, ps, rs) = case args of
            [m, p, r] -> (m, p, r)
            _ -> error "usage: bench MODE PAIRS ROUNDS | bench duplex MODE PAIRS MESSAGES"
    let pairs = read ps :: Int
        rounds = read rs :: Int
        mk = case mode of
            "mio" -> rawOps Mio.threadWaitRead Mio.threadWaitWrite Mio.closeFdWith
            "compat" -> rawOps C.threadWaitRead C.threadWaitWrite C.closeFdWith
            "guard" -> guardOps
            _ -> error "mode: mio | compat | guard"
        msg = BC.pack "x"
    conns <- replicateM pairs $ do
        (a, b) <- socketPair
        (,) <$> mk a <*> mk b
    start <- newEmptyMVar
    dones <- forM conns $ \(ca, cb) -> do
        _ <- forkIO $ replicateM_ rounds (opRecv cb >>= opSend cb)
        d <- newEmptyMVar
        _ <- forkIO $ do
            readMVar start
            replicateM_ rounds (opSend ca msg >> opRecv ca)
            putMVar d ()
        return d
    threadDelay 100000
    t0 <- getMonotonicTimeNSec
    putMVar start ()
    mapM_ takeMVar dones
    t1 <- getMonotonicTimeNSec
    forM_ conns $ \(ca, cb) -> opClose ca >> opClose cb
    let secs = fromIntegral (t1 - t0) / 1e9 :: Double
        total = fromIntegral (pairs * rounds) :: Double
    n <- getNumCapabilities
    printf "%s %d %d %.0f\n" mode n pairs (total / secs)
    dbg <- lookupEnv "BENCH_STATS"
    case dbg of
        Just _ | mode == "compat" -> C.compatStats >>= print
        _ -> return ()
