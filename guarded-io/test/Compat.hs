{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE ScopedTypeVariables #-}
module Main (main) where

import Control.Concurrent hiding (threadWaitRead, threadWaitReadSTM, threadWaitWrite, threadWaitWriteSTM)
import Control.Concurrent.STM hiding (check)
import Control.Exception
import Control.Monad
import qualified Data.ByteString as B
import qualified Data.ByteString.Char8 as BC
import Data.IORef
import Foreign.C.Error (Errno (..), eBADF)
import GHC.Conc (listThreads, threadStatus)
import GHC.IO.Exception (IOException (..))
import System.Environment (lookupEnv)
import System.Exit
import Foreign.C.Types (CUInt (..))
import System.IO
import System.IO.Unsafe (unsafePerformIO)
import System.Posix.Types (Fd)
import System.Timeout

import System.IO.Guarded.Compat
import System.IO.Guarded.Posix (closeFd, fdValid, rawRecv, rawSend, socketPair)

foreign import ccall safe "sleep" c_sleep :: CUInt -> IO CUInt

check :: Bool -> String -> IO ()
check ok msg = unless ok (throwIO (userError ("期待と違う: " ++ msg)))

runTest :: (String, IO ()) -> IO Bool
runTest (name, act) = do
    r <- try (timeout 60000000 act)
    case r of
        Right (Just ()) -> putStrLn ("[OK  ] " ++ name) >> return True
        Right Nothing -> do
            ws <- compatWaits
            es <- compatDump
            st <- compatStats
            ts <- listThreads
            sts <- mapM (\t -> (,) t <$> threadStatus t) ts
            hPutStrLn stderr (show sts)
            readIORef progress >>= hPutStrLn stderr . show
            putStrLn ("[FAIL] " ++ name ++ ": 60 秒で終わらない " ++ show ws ++ " " ++ show es ++ " " ++ show st) >> return False
        Left e -> putStrLn ("[FAIL] " ++ name ++ ": " ++ show (e :: SomeException)) >> return False

eventually :: String -> IO Bool -> IO ()
eventually what cond = go (500 :: Int)
  where
    go 0 = throwIO (userError ("5 秒待っても成り立たない: " ++ what))
    go n = do
        ok <- cond
        unless ok (threadDelay 10000 >> go (n - 1))

spawn :: IO a -> IO (ThreadId, MVar (Either SomeException a))
spawn act = do
    v <- newEmptyMVar
    -- 子スレッドは親の mask の状態を引き継ぐ。mask_ が無いと、try の前に kill が届きうる。
    t <- mask_ $ forkIOWithUnmask $ \unmask -> try (unmask act) >>= putMVar v
    return (t, v)

isBadFd :: Either SomeException a -> Bool
isBadFd (Left e) = case fromException e of
    Just ioe -> ioe_errno ioe == Just (let Errno n = eBADF in n)
    _ -> False
isBadFd _ = False

-- network と同じ形: 試す → EAGAIN なら待つ → やり直す
recvW :: Fd -> Int -> IO B.ByteString
recvW fd n = do
    r <- rawRecv fd n
    case r of
        Just bs -> return bs
        Nothing -> threadWaitRead fd >> recvW fd n

sendAllW :: Fd -> B.ByteString -> IO ()
sendAllW fd bs
    | B.null bs = return ()
    | otherwise = do
        r <- rawSend fd bs
        case r of
            Just k -> sendAllW fd (B.drop k bs)
            Nothing -> threadWaitWrite fd >> sendAllW fd bs

recvExact :: Fd -> Int -> IO B.ByteString
recvExact fd n = go n []
  where
    go 0 acc = return (B.concat (reverse acc))
    go k acc = do
        bs <- recvW fd k
        if B.null bs then return (B.concat (reverse acc)) else go (k - B.length bs) (bs : acc)

entries :: IO Int
entries = csEntries <$> compatStats

noEntries :: IO ()
noEntries = eventually "エントリが残っていない" ((== 0) <$> entries)

close :: Fd -> IO ()
close = closeFdWith closeFd

------------------------------------------------------------------------

testEcho :: IO ()
testEcho = do
    (a, b) <- socketPair
    (_, done) <- spawn $ forM_ [1 .. 5000 :: Int] $ \_ -> recvExact b 5 >>= sendAllW b
    forM_ [1 .. 5000 :: Int] $ \i -> do
        let msg = BC.pack (take 5 (show (10000 + i)))
        sendAllW a msg
        r <- recvExact a 5
        check (r == msg) "エコーの内容"
    r <- takeMVar done
    check (either (const False) (const True) r) ("エコー側: " ++ either show (const "") r)
    close a >> close b
    noEntries

testLevel :: IO ()
testLevel = do
    (a, b) <- socketPair
    sendAllW a (BC.pack "x")
    threadDelay 20000
    -- すでに読める状態で待つ(EAGAIN を見ていない)。level の意味なら、すぐ戻る。
    rs <- forM [1 .. 4 :: Int] $ \_ -> spawn (threadWaitRead b)
    forM_ rs $ \(_, v) -> takeMVar v >>= \r -> check (either (const False) (const True) r) "待ちが戻る"
    -- 先に待っているスレッドがいる所へ、後から参加しても戻る。
    (_, v1) <- spawn (threadWaitWrite b)
    takeMVar v1 >>= \r -> check (either (const False) (const True) r) "書きの待ちが戻る"
    close a >> close b
    noEntries

testCloseWakes :: IO ()
testCloseWakes = do
    (a, b) <- socketPair
    cnt <- newIORef (0 :: Int)
    ws <- forM [1 .. 3 :: Int] $ \_ -> spawn (threadWaitRead b)
    eventually "3 本が待っている" ((== 3) . length <$> compatWaits)
    closeFdWith (\fd -> atomicModifyIORef' cnt (\n -> (n + 1, ())) >> closeFd fd) b
    forM_ ws $ \(_, v) -> takeMVar v >>= \r -> check (isBadFd r) ("EBADF で起きる: " ++ either show (const "ok") r)
    n <- readIORef cnt
    check (n == 1) "close アクションは 1 回"
    ok <- fdValid b
    check (not ok) "fd は閉じている"
    close a
    noEntries

testClosedFd :: IO ()
testClosedFd = do
    (a, b) <- socketPair
    close b
    r <- try (threadWaitRead b)
    check (isBadFd r) ("閉じた fd への待ちは EBADF: " ++ either show (const "ok") r)
    noEntries
    -- 番号が再利用された後は、新しい fd として普通に待てる。
    (c, d) <- socketPair
    sendAllW c (BC.pack "y")
    r2 <- recvW d 1
    check (r2 == BC.pack "y") "再利用後の fd"
    mapM_ close [a, c, d]
    noEntries

testTimeout :: IO ()
testTimeout = do
    (a, b) <- socketPair
    r <- timeout 50000 (threadWaitRead b)
    check (r == Nothing) "timeout で抜ける"
    noEntries
    sendAllW a (BC.pack "z")
    r2 <- recvW b 1
    check (r2 == BC.pack "z") "その後も使える"
    close a >> close b
    noEntries

testSTM :: IO ()
testSTM = do
    (a, b) <- socketPair
    -- 起きる
    (w1, _) <- threadWaitReadSTM b
    r0 <- atomically ((Just <$> w1) `orElse` return Nothing)
    check (r0 == Nothing) "まだ読めない"
    sendAllW a (BC.pack "s")
    atomically w1
    -- 起きた後は、取り消しを呼ばなくてもエントリが残らない(network の waitReadSocketSTM の形)
    noEntries
    -- 取り消し
    _ <- recvW b 1
    (_, c2) <- threadWaitReadSTM b
    eventually "STM の待ちが見える" ((== 1) . length <$> compatWaits)
    c2
    c2
    noEntries
    -- close で EBADF
    (w3, _) <- threadWaitReadSTM b
    close b
    r3 <- try (atomically w3)
    check (isBadFd r3) "STM の待ちが EBADF で起きる"
    close a
    noEntries

progress :: IORef (Int, Fd, Fd)
progress = unsafePerformIO (newIORef (0, 0, 0))
{-# NOINLINE progress #-}

testStress :: IO ()
testStress = do
    forM_ [1 .. 2000 :: Int] $ \i -> do
        (a, b) <- socketPair
        writeIORef progress (i, a, b)
        rs <- forM [1 .. (1 + i `mod` 3)] $ \_ -> spawn (recvW b 1)
        when (i `mod` 2 == 0) yield
        case i `mod` 4 of
            0 -> close b
            1 -> sendAllW a (BC.pack "abc")
            2 -> forM_ rs (\(t, _) -> killThread t)
            _ -> close a -- 相手が EOF を見る
        forM_ rs $ \(_, v) -> void (takeMVar v)
        close a >> close b
    noEntries
    st <- compatStats
    hPutStrLn stderr ("  " ++ show st)

testEchoMany :: IO ()
testEchoMany = do
    dones <- forM [1 .. 200 :: Int] $ \i -> do
        (a, b) <- socketPair
        (_, d1) <- spawn $ let loop = do bs <- recvW b 4096; unless (B.null bs) (sendAllW b bs >> loop) in loop
        (_, d2) <- spawn $ forever $ do
            sendAllW a (BC.pack "ping")
            void (recvExact a 4)
        _ <- forkIO $ do
            threadDelay (1000 * (i `mod` 50))
            if even i then close a >> close b else close b >> close a
        return [d1, d2]
    forM_ (concat dones) $ \v -> void (takeMVar v)
    noEntries

main :: IO ()
main = do
    hSetBuffering stdout LineBuffering
    -- 停止の調査用。Haskell のタイマーを使わずに(safe な FFI の sleep で)8 秒後に状態を出す。
    dbg <- lookupEnv "COMPAT_TEST_WATCHDOG"
    forM_ dbg $ \_ -> forkIO $ do
        _ <- c_sleep 8
        ts <- listThreads
        sts <- mapM (\t -> (,) t <$> threadStatus t) ts
        es <- compatDump
        ws <- compatWaits
        p1 <- readIORef progress
        hPutStrLn stderr ("WATCHDOG " ++ show p1 ++ " " ++ show sts ++ " " ++ show es ++ " " ++ show ws)
    rs <-
        mapM
            runTest
            [ ("エコー 5000 回(待ちのたびに ADD / DEL)", testEcho)
            , ("level の意味: すでに読めるなら戻る", testLevel)
            , ("closeFdWith が待ちを EBADF で起こし、close は 1 回", testCloseWakes)
            , ("閉じた fd への待ちは EBADF、番号の再利用後は普通に使える", testClosedFd)
            , ("timeout で待ちを抜けられる", testTimeout)
            , ("STM の待ち: 起床、取り消し、close", testSTM)
            , ("待ちと close と kill の競合 2000 回", testStress)
            , ("エコー 200 本を無作為な時点で close", testEchoMany)
            ]
    if and rs then exitSuccess else exitFailure
