{-# LANGUAGE ScopedTypeVariables #-}
module Main (main) where

import Control.Concurrent
import Control.Concurrent.STM hiding (check)
import Control.Exception
import Control.Monad
import qualified Data.ByteString as B
import qualified Data.ByteString.Char8 as BC
import Data.IORef
import System.Exit
import System.IO
import System.Timeout

import System.IO.Guarded

------------------------------------------------------------------------
-- 小さなテストの枠

check :: Bool -> String -> IO ()
check ok msg = unless ok (throwIO (userError ("期待と違う: " ++ msg)))

runTest :: (String, IO ()) -> IO Bool
runTest (name, act) = do
    r <- try (timeout 60000000 act)
    case r of
        Right (Just ()) -> putStrLn ("[OK  ] " ++ name) >> return True
        Right Nothing -> putStrLn ("[FAIL] " ++ name ++ ": 60 秒で終わらない") >> return False
        Left e -> putStrLn ("[FAIL] " ++ name ++ ": " ++ show (e :: SomeException)) >> return False

-- | 条件が成り立つまで待つ(最大 5 秒)。
eventually :: String -> IO Bool -> IO ()
eventually what cond = go (500 :: Int)
  where
    go 0 = throwIO (userError ("5 秒待っても成り立たない: " ++ what))
    go n = do
        ok <- cond
        unless ok (threadDelay 10000 >> go (n - 1))

guardPair :: IO (Guard, Guard)
guardPair = do
    (a, b) <- socketPair
    (,) <$> newGuard a <*> newGuard b

-- | スレッドを起動し、結果(例外を含む)を MVar で受け取る。
spawn :: IO a -> IO (ThreadId, MVar (Either SomeException a))
spawn act = do
    v <- newEmptyMVar
    -- 子スレッドは親の mask の状態を引き継ぐ。mask_ が無いと、try の前に kill が届きうる。
    t <- mask_ $ forkIOWithUnmask $ \unmask -> try (unmask act) >>= putMVar v
    return (t, v)

isClosed :: Either SomeException a -> Bool
isClosed (Left e) = case fromException e of
    Just (GuardClosed _) -> True
    _ -> False
isClosed _ = False

-- | close されるか、相手が切れるまでエコーする。
echoLoop :: Guard -> IO ()
echoLoop g = do
    bs <- guardRecv g 4096
    unless (B.null bs) (guardSendAll g bs >> echoLoop g)

baseline :: IO Int
baseline = msGuards <$> (getSystemManager >>= managerStats)

------------------------------------------------------------------------
-- テスト

-- 読み待ちが何度もあるセッション。待ちごとの epoll_ctl は無い。
testEcho :: IO ()
testEcho = do
    n0 <- baseline
    (ga, gb) <- guardPair
    (_, ev) <- spawn (echoLoop gb)
    forM_ [1 :: Int .. 5000] $ \i -> do
        let msg = BC.pack ("ping " ++ show i)
        guardSendAll ga msg
        r <- guardRecv ga 4096
        check (r == msg) ("echo " ++ show i)
    closeGuard ga
    _ <- takeMVar ev
    closeGuard gb
    n1 <- baseline
    check (n0 == n1) "ガードが表に残っていない"

-- 設計書 8 節の未確認事項: ADD の時点ですでに読めるなら、通知が出る。
testAddTimeNotify :: IO ()
testAddTimeNotify = do
    (a, b) <- socketPair
    gb <- newGuard b
    guardSendAll gb (BC.pack "early")
    threadDelay 20000
    ga <- newGuard a
    eventually "ADD 時の通知で read が ready になる" (giReadReady <$> guardInfo ga)
    r <- guardRecv ga 16
    check (r == BC.pack "early") "先に届いていたデータを読める"
    closeGuard ga >> closeGuard gb

-- close は待っているスレッドを起こし、fd を閉じる。
testCloseWakesWaiter :: IO ()
testCloseWakesWaiter = do
    (ga, gb) <- guardPair
    (_, rv) <- spawn (guardRecv ga 16)
    eventually "reader が待ちに入る" ((== 1) . length . giReadWaiters <$> guardInfo ga)
    closeGuard ga
    r <- takeMVar rv
    check (isClosed r) "待っていた reader は GuardClosed を受け取る"
    ok <- fdValid (guardFd ga)
    check (not ok) "fd は閉じている"
    ph <- giPhase <$> guardInfo ga
    check (ph == Closed) "状態は Closed"
    closeGuard gb

-- 閉じた後の利用は、番号が再利用されても、古いガードではエラーになる。
testUseAfterClose :: IO ()
testUseAfterClose = do
    (ga, gb) <- guardPair
    let oldFd = guardFd ga
    closeGuard ga >> closeGuard gb
    -- 同じ番号が再利用されるまで、ソケット対を作る
    let reuse acc (0 :: Int) = return (acc, Nothing)
        reuse acc k = do
            (x, y) <- socketPair
            if x == oldFd || y == oldFd then return (acc, Just (x, y)) else reuse ((x, y) : acc) (k - 1)
    (others, hit) <- reuse [] 50
    case hit of
        Nothing -> check False "fd 番号が再利用されなかった(テストの前提)"
        Just (x, y) -> do
            gx <- newGuard x
            gy <- newGuard y
            r <- try (guardRecv ga 16)
            check (isClosed r) "古いガードは、再利用後も GuardClosed"
            w <- try (guardSendAll ga (BC.pack "x"))
            check (isClosed w) "古いガードへの書き込みも GuardClosed"
            -- 新しいソケットには、古いガードの操作が何も届いていない
            guardSendAll gx (BC.pack "new")
            n <- guardRecv gy 16
            check (n == BC.pack "new") "再利用した番号の新しいガードは正常"
            closeGuard gx >> closeGuard gy
    forM_ others $ \(x, y) -> closeFd x >> closeFd y

-- close(2) は、保持しているスレッドが抜けるまで実行されない。
testCloseWaitsForHolder :: IO ()
testCloseWaitsForHolder = do
    (ga, gb) <- guardPair
    entered <- newEmptyMVar
    gate <- newEmptyMVar
    (_, hv) <- spawn $ withReadReady ga $ \_ -> do
        putMVar entered ()
        takeMVar gate
        return (Just ())
    takeMVar entered
    (_, cv) <- spawn (closeGuard ga)
    eventually "Closing になる" ((== Closing) . giPhase <$> guardInfo ga)
    threadDelay 50000
    done <- isEmptyMVar cv
    check done "保持がある間、close は終わらない"
    ok <- fdValid (guardFd ga)
    check ok "保持がある間、fd は開いたまま"
    r <- try (guardRecv ga 1)
    check (isClosed r) "Closing の間、新しい操作は GuardClosed"
    putMVar gate ()
    _ <- takeMVar hv
    _ <- takeMVar cv
    ok' <- fdValid (guardFd ga)
    check (not ok') "保持が無くなったら、fd は閉じる"
    closeGuard gb

-- timeout(非同期例外)で待ちを抜けられ、ガードは使い続けられる。
testTimeout :: IO ()
testTimeout = do
    (ga, gb) <- guardPair
    r <- timeout 50000 (guardRecv ga 16)
    check (r == Nothing) "timeout で抜ける"
    i <- guardInfo ga
    check (null (giReadWaiters i) && giRefs i == 0) "待ちも保持も残らない"
    guardSendAll gb (BC.pack "after")
    r' <- guardRecv ga 16
    check (r' == BC.pack "after") "timeout の後も使える"
    closeGuard ga >> closeGuard gb

-- Single の向きを 2 つのスレッドが使うと、後から来た方がエラーになる。
testSingle :: IO ()
testSingle = do
    mgr <- getSystemManager
    (a, b) <- socketPair
    ga <- newGuardWith mgr Single Shared a
    gb <- newGuard b
    (_, rv) <- spawn (guardRecv ga 16)
    eventually "reader が待ちに入る" ((== 1) . length . giReadWaiters <$> guardInfo ga)
    r <- try (guardRecv ga 16)
    case r of
        Left (GuardBusy _ DRead) -> return ()
        other -> check False ("GuardBusy を期待: " ++ show (fmap (const ()) other))
    -- 書き側は Shared なので影響を受けない
    guardSendAll ga (BC.pack "w")
    guardSendAll gb (BC.pack "r")
    x <- takeMVar rv
    check (either (const False) (== BC.pack "r") x) "先の reader は読める"
    closeGuard ga >> closeGuard gb

-- 待ちの状態を外から取得できる。
testSnapshot :: IO ()
testSnapshot = do
    mgr <- getSystemManager
    (ga, gb) <- guardPair
    (tid, rv) <- spawn (guardRecv ga 16)
    eventually "reader が待ちに入る" ((== 1) . length . giReadWaiters <$> guardInfo ga)
    is <- lookupFd mgr (guardFd ga)
    check (length is == 1) "fd 番号でガードを引ける"
    let i = head is
    check (map wiThread (giReadWaiters i) == [tid]) "待っているスレッドが分かる"
    check (map wiThread (giReadHolders i) == [tid]) "操作中のスレッドが分かる"
    check (giPhase i == Open && giRefs i == 1) "状態と保持の数が分かる"
    closeGuard ga
    _ <- takeMVar rv
    closeGuard gb

-- 書き側の待ち。受け手が遅いと、送り手は書ける状態を何度も待つ。
testBigWrite :: IO ()
testBigWrite = do
    (ga, gb) <- guardPair
    let total = 8 * 1024 * 1024
        chunk = B.replicate 65536 120
    (_, wv) <- spawn $ do
        replicateM_ (total `div` B.length chunk) (guardSendAll ga chunk)
        closeGuard ga
    let recvAll acc = do
            bs <- guardRecv gb 30000
            if B.null bs then return acc else recvAll (acc + B.length bs)
    n <- recvAll 0
    w <- takeMVar wv
    check (either (const False) (const True) w) "送り手は正常に終わる"
    check (n == total) ("全バイトを受け取る: " ++ show n)
    closeGuard gb

-- 1 つの listen ソケットを複数のスレッドが待つ(先頭だけ起こす + バトン渡し)。
-- kills > 0 なら、途中で acceptor を kill する(バトンを持ったまま抜ける場合を含む)。
acceptTest :: Int -> Int -> Int -> IO ()
acceptTest acceptors kills total = do
    (lfd, port) <- listenLoopback 1024
    lg <- newGuard lfd
    count <- newIORef (0 :: Int)
    let acceptor = forever $ mask_ $ do
            fd <- guardAccept lg
            closeFd fd
            atomicModifyIORef' count (\c -> (c + 1, ()))
    ws <- replicateM acceptors (spawn acceptor)
    let burst = 25
        client = do
            fd <- connectLoopbackStart port
            g <- newGuard fd
            guardConnectFinish g
            closeGuard g
    forM_ (zip [0 :: Int ..] (replicate (total `div` burst) burst)) $ \(k, n) -> do
        cs <- replicateM n (spawn client)
        when (k < kills) $ killThread (fst (ws !! k))
        forM_ cs $ \(_, v) -> do
            r <- takeMVar v
            check (either (const False) (const True) r) ("client: " ++ show r)
    eventually "すべての接続が accept される" ((== total) <$> readIORef count)
    closeGuard lg
    rs <- mapM (takeMVar . snd) ws
    let killed = length [() | Left e <- rs, Just ThreadKilled <- [fromException e]]
    check (killed == kills) "kill した数"
    check (length (filter isClosed rs) == acceptors - kills) "残りの acceptor は GuardClosed で終わる"

-- bowline の「表の汚れ」の形: 待ちと close を競わせ、番号を再利用し続ける。
testReuseStorm :: IO ()
testReuseStorm = do
    mgr <- getSystemManager
    e0 <- msCtlErrors <$> managerStats mgr
    n0 <- baseline
    workers <- forM [1 :: Int .. 4] $ \_ -> spawn $ forM_ [1 :: Int .. 1000] $ \i -> do
        (ga, gb) <- guardPair
        (_, rv) <- spawn (guardRecv ga 16)
        when (even i) yield
        closeGuard ga
        r <- takeMVar rv
        check (isClosed r) ("reader は GuardClosed: " ++ show r)
        closeGuard gb
    forM_ workers $ \(_, v) -> takeMVar v >>= either throwIO return
    st <- managerStats mgr
    check (msCtlErrors st == e0) "epoll_ctl の失敗が無い"
    check (msGuards st == n0) "ガードが表に残っていない"

-- エコーの最中に、どちらかの端を無作為な時点で閉じる。全スレッドが終わること。
testChaos :: IO ()
testChaos = do
    n0 <- baseline
    seed <- newIORef (12345 :: Int)
    let rand k = atomicModifyIORef' seed $ \s ->
            let s' = (s * 1103515245 + 12345) `mod` 2147483648 in (s', (s' `div` 65536) `mod` k)
    sessions <- forM [1 :: Int .. 200] $ \_ -> do
        (ga, gb) <- guardPair
        (_, ev) <- spawn (echoLoop gb)
        (_, cv) <- spawn $ forM_ [1 :: Int .. 200] $ \i -> do
            let msg = BC.pack (show i)
            guardSendAll ga msg
            r <- guardRecv ga 64
            check (r == msg || B.null r) "echo の中身"
        d <- rand 3000
        side <- rand 2
        (_, xv) <- spawn $ do
            threadDelay d
            closeGuard (if side == 0 then ga else gb)
        return (ga, gb, [ev, cv], xv)
    forM_ sessions $ \(ga, gb, vs, xv) -> do
        _ <- takeMVar xv
        closeGuard ga
        closeGuard gb
        mapM_ takeMVar vs
        -- 番号はすぐ再利用されうるので、fd ではなく状態を見る
        pa <- giPhase <$> guardInfo ga
        pb <- giPhase <$> guardInfo gb
        check (pa == Closed && pb == Closed) "両端とも Closed"
    n1 <- baseline
    check (n0 == n1) "ガードが表に残っていない"

------------------------------------------------------------------------

testSTM :: IO ()
testSTM = do
    (a, b) <- guardPair
    -- まだ読めない → データが来たら起きる
    (w1, _) <- guardWaitSTM DRead b
    r0 <- atomically ((Just <$> w1) `orElse` return Nothing)
    check (r0 == Nothing) "まだ読めない"
    guardSendAll a (BC.pack "s")
    atomically w1
    -- すでに読める状態で登録すると、すぐ成功する(level)
    (w2, _) <- guardWaitSTM DRead b
    atomically w2
    bs <- guardRecv b 16
    check (bs == BC.pack "s") "STM の待ちの後で読める"
    -- 取り消し。待ちの一覧から消える
    (_, c3) <- guardWaitSTM DRead b
    i1 <- guardInfo b
    check (length (giReadWaiters i1) == 1) "STM の待ちが見える"
    c3 >> c3
    i2 <- guardInfo b
    check (null (giReadWaiters i2)) "取り消すと消える"
    -- STM の待ちがいても、ふつうの読みは起こされる
    (w4, _) <- guardWaitSTM DRead b
    (_, v) <- spawn (guardRecv b 16)
    eventually "読みが待っている" ((== 2) . length . giReadWaiters <$> guardInfo b)
    guardSendAll a (BC.pack "t")
    r4 <- takeMVar v
    check (either (const False) (== BC.pack "t") r4) "読みが起きる"
    atomically w4
    -- close で GuardClosed
    (w5, _) <- guardWaitSTM DRead b
    closeGuard b
    r5 <- try (atomically w5)
    check (isClosed r5) "STM の待ちが GuardClosed で起きる"
    r6 <- try (guardWaitSTM DRead b)
    check (isClosed (() <$ r6)) "閉じた後の登録は GuardClosed"
    closeGuard a

testGuardWait :: IO ()
testGuardWait = do
    (a, b) <- guardPair
    guardWait DWrite a
    r <- timeout 50000 (guardWait DRead b)
    check (r == Nothing) "読めない間は待つ"
    guardSendAll a (BC.pack "x")
    guardWait DRead b
    guardWait DRead b
    bs <- guardRecv b 16
    check (bs == BC.pack "x") "待った後で読める"
    closeGuard a >> closeGuard b

testCloseWith :: IO ()
testCloseWith = do
    (a, b) <- guardPair
    cnt <- newIORef (0 :: Int)
    (_, v) <- spawn (guardRecv b 16)
    eventually "読みが待っている" ((== 1) . length . giReadWaiters <$> guardInfo b)
    closeGuardWith (\fd -> atomicModifyIORef' cnt (\n -> (n + 1, ())) >> closeFd fd) b
    closeGuardWith (\_ -> atomicModifyIORef' cnt (\n -> (n + 1, ()))) b
    r <- takeMVar v
    check (isClosed r) "待ちは GuardClosed で起きる"
    n <- readIORef cnt
    check (n == 1) "アクションは 1 回"
    -- アクションの例外は、close を呼んだスレッドに届く
    r2 <- try (closeGuardWith (\_ -> throwIO (userError "boom")) a)
    check (either (\e -> show (e :: SomeException) == "user error (boom)") (const False) r2) "例外が届く"
    closeFd (guardFd a)
    -- detach は fd を閉じない
    (c, d) <- guardPair
    detachGuard c
    ok <- fdValid (guardFd c)
    check ok "detach の後も fd は開いている"
    r3 <- try (guardRecv c 16)
    check (isClosed r3) "detach の後、ガードは使えない"
    closeFd (guardFd c)
    closeGuard d

main :: IO ()
main = do
    hSetBuffering stdout LineBuffering
    rs <-
        mapM
            runTest
            [ ("echo: 読み待ちを 5000 回くり返す", testEcho)
            , ("ADD の時点で読める場合の通知", testAddTimeNotify)
            , ("close が待ちを起こす", testCloseWakesWaiter)
            , ("閉じた後の利用と、番号の再利用", testUseAfterClose)
            , ("close は保持を待つ", testCloseWaitsForHolder)
            , ("timeout で待ちを抜ける", testTimeout)
            , ("Single の違反", testSingle)
            , ("待ちの状態の取得", testSnapshot)
            , ("書き側の待ち(8 MiB)", testBigWrite)
            , ("accept: 4 スレッド、500 接続", acceptTest 4 0 500)
            , ("accept: 8 スレッド、途中で 5 本を kill、500 接続", acceptTest 8 5 500)
            , ("待ちと close の競合 + 番号の再利用(4000 回)", testReuseStorm)
            , ("エコー 200 本を無作為な時点で close", testChaos)
            , ("STM の待ち: 起床、すでに ready、取り消し、close", testSTM)
            , ("guardWait は level の意味で待つ", testGuardWait)
            , ("closeGuardWith のアクションは 1 回、detachGuard は fd を閉じない", testCloseWith)
            ]
    st <- getSystemManager >>= managerStats
    putStrLn ("統計: " ++ show st)
    if and rs then exitSuccess else exitFailure
