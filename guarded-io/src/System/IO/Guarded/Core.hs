{-# LANGUAGE BangPatterns #-}

-- | ガードオブジェクトによる I/O 待ちの中核。
--
-- 設計は DESIGN-guarded-eventmanager.md の 4 節と 9.5 節に対応する。
--
-- 守っている規則:
--
-- * ガードの状態('GState')は 1 つの 'IORef' に置き、'modifyStrict' だけで更新する。
--   「Closing の確認」と「待ちの列に入る」が 1 つの原子的な操作になる。
-- * 'mask' の区間には、ブロックしうる操作も、例外を投げる操作も入れない。
--   システムコールは errno を値で返す。起こす操作は 'tryPutMVar'。
-- * 待ち('takeMVar')と、利用者の操作だけが、割り込み可能な区間で動く。
module System.IO.Guarded.Core
    ( -- * Manager
      Manager
    , newManager
    , getSystemManager

      -- * ガード
    , Guard
    , Sharing (..)
    , Dir (..)
    , GuardError (..)
    , newGuard
    , newGuardWith
    , guardFd
    , closeGuard
    , closeGuardWith
    , detachGuard
    , withReadReady
    , withWriteReady
    , guardWait
    , guardWaitSTM

      -- * 状態の取得
    , Phase (..)
    , WaitInfo (..)
    , GuardInfo (..)
    , ManagerStats (..)
    , guardInfo
    , managerGuards
    , lookupFd
    , managerStats
    ) where

import Control.Concurrent
import Control.Concurrent.STM
import Control.Exception
import Control.Monad
import Data.IORef
import qualified Data.Map.Strict as M
import Data.Word
import Debug.Trace (traceEventIO)
import Foreign.C.Types
import Foreign.Marshal.Array
import Foreign.Ptr
import Foreign.Storable (peekElemOff)
import GHC.Clock (getMonotonicTimeNSec)
import GHC.Conc (labelThread)
import System.Environment (lookupEnv)
import System.IO
import System.IO.Unsafe (unsafePerformIO)
import System.Posix.Types (Fd (..))

import System.IO.Guarded.Atomic

------------------------------------------------------------------------
-- FFI

foreign import ccall unsafe "hs_guarded_epoll_create"
    c_epoll_create :: IO CInt

foreign import ccall unsafe "hs_guarded_inject_start"
    c_inject_start :: Ptr CInt -> CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_epoll_ctl"
    c_epoll_ctl :: CInt -> CInt -> CInt -> Word64 -> IO CInt

-- ブロックするので safe。
foreign import ccall safe "hs_guarded_epoll_wait"
    c_epoll_wait :: CInt -> Ptr Word64 -> Ptr Word32 -> CInt -> CInt -> IO CInt

-- timeout 0 でだけ呼ぶ(ブロックしない)。
foreign import ccall unsafe "hs_guarded_epoll_wait"
    c_epoll_poll :: CInt -> Ptr Word64 -> Ptr Word32 -> CInt -> CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_epoll_ctl_dirs"
    c_epoll_ctl_dirs :: CInt -> CInt -> CInt -> Word64 -> CInt -> IO CInt

foreign import ccall unsafe "hs_guarded_close"
    c_close :: CInt -> IO CInt

-- 向き(1 = 読み、2 = 書き)について、いま ready なら 0 以外。ブロックしない。
foreign import ccall unsafe "hs_guarded_poll"
    c_poll :: CInt -> CInt -> IO CInt

opAdd, opMod, opDel :: CInt
opAdd = 0
opMod = 1
opDel = 2

------------------------------------------------------------------------
-- 型

-- | 待ちの向き。
data Dir = DRead | DWrite
    deriving (Eq, Show)

-- | 同じ向きの操作を、複数のスレッドが同時に行ってよいか。
--
-- 'Single' は宣言した制約の検査で、違反した側は待たずに 'GuardBusy' を受け取る。
data Sharing = Shared | Single
    deriving (Eq, Show)

-- | ガードの状態。
data Phase
    = Open
    | -- | close が始まった。保持が残っている
      Closing
    | -- | 保持が 0 になり、DEL と close(2) を実行中
      Finalizing
    | Closed
    deriving (Eq, Show)

data GuardError
    = -- | 閉じた(閉じつつある)ガードを使おうとした
      GuardClosed Fd
    | -- | 'Single' の向きを、別のスレッドが使用中
      GuardBusy Fd Dir
    | -- | epoll への登録に失敗した。負でない errno
      GuardRegisterFailed Fd Int
    deriving (Eq, Show)

instance Exception GuardError

data Waiter = Waiter
    { wThread :: !ThreadId
    , wSince :: !Word64
    , wVar :: !(MVar ())
    , wWokenAt :: !(IORef Word64)
    -- ^ 起こされた時刻(起床の遅れの計測用)
    , wTv :: !(Maybe (TVar Int))
    -- ^ STM の待ちだけが持つ。0: 待ち、1: ready、2: 閉じられた
    }

data Holder = Holder
    { hThread :: !ThreadId
    , hSince :: !Word64
    }

-- | 向きごとの close の進み具合。
data DPhase
    = DOpen
    | -- | close が始まった。この向きの保持が残っている
      DClosing
    | -- | close が始まっていて、この向きの保持は無くなった
      DDrained
    deriving (Eq)

-- | 向きごとの状態。読み側と書き側で、別々の 'IORef' に置く。
--
-- 1 つにまとめると、同じソケットを読むスレッドと書くスレッドが、待たずに成功する経路でも
-- 同じ 'IORef' を更新し合うことになる(UDP サーバーの受信と送信がこの形)。
data Slot = Slot
    { slPhase :: !DPhase
    , slRefs :: !Int
    -- ^ この向きの保持の数
    , slReady :: !Bool
    , slTick :: !Word64
    , slQueue :: ![Waiter]
    , slHolders :: ![Holder]
    , slSharing :: !Sharing
    , slEmptyRun :: !Int
    -- ^ 計測用: 通知が来たが列が空だった、が続いている回数
    }

data CloseState
    = NotClosing
    | -- | close が始まった。fd を閉じるアクション
      CloseRequested !(IO ())
    | CloseDone

data Guard = Guard
    { gFd :: !Fd
    , gCookie :: !Word64
    , gRead :: !(IORef Slot)
    , gWrite :: !(IORef Slot)
    , gClose :: !(IORef CloseState)
    , gPending :: !Counter
    -- ^ まだ保持が残っている向きの数(2 から始まる)。0 にしたスレッドが後始末をする
    , gClosed :: !(MVar (Either SomeException ()))
    , gMgr :: !Manager
    , gHome :: !(IORef CInt)
    -- ^ いまの登録先の epoll。待つスレッドの capability に合わせて移ることがある
    , gLock :: !(IORef Bool)
    -- ^ epoll の登録を操作する間(移動、ONESHOT の戻し、後始末の DEL)だけ取る、短いロック
    }

data Counters = Counters
    { cPolls :: !Counter
    , cEvents :: !Counter
    , cStale :: !Counter
    , cWakeups :: !Counter
    , cSpurious :: !Counter
    , cBaton :: !Counter
    , cCtlErrors :: !Counter
    , cCtlMaxNs :: !Counter
    , cPollErrors :: !Counter
    , cWakeLatNs :: !Counter
    , cWakeLatN :: !Counter
    , cMigrations :: !Counter
    , cNotR :: !Counter
    , cNotREmpty :: !Counter
    , cNotW :: !Counter
    , cNotWEmpty :: !Counter
    , cEvEmpty :: !Counter
    , cWakeLocalN :: !Counter
    , cWakeLocalNs :: !Counter
    , cWakeCrossN :: !Counter
    , cWakeCrossNs :: !Counter
    , cMigrateNs :: !Counter
    , cRearmN :: !Counter
    , cRearmNs :: !Counter
    , cPollBlk :: !Counter
    , cPollBlkEmpty :: !Counter
    , cPollHot :: !Counter
    , cPollHotEmpty :: !Counter
    , cRunR :: ![Counter]
    , cRunW :: ![Counter]
    , cLastPoll :: !(IORef Word64)
    }

data Manager = Manager
    { mEpfds :: ![CInt]
    -- ^ capability ごとに 1 つ。それぞれに poller スレッドが 1 本
    , mTable :: !(IORef (M.Map Word64 Guard))
    , mNext :: !Counter
    , mCounters :: !Counters
    }

------------------------------------------------------------------------
-- 小道具

-- | 空振りの続いた回数の度数分布の、最後の枠(これ以上はまとめる)。
runMax :: Int
runMax = 64

bump :: Counter -> IO ()
bump = incrCounter

-- | eventlog への出力は、環境変数 GUARDED_IO_TRACE がある時だけ。
-- 'traceEventIO' は、eventlog が無効でも文字列を組み立てるので、常に呼ぶと待ちの経路が遅くなる。
traceEnabled :: Bool
traceEnabled = unsafePerformIO (maybe False (const True) <$> lookupEnv "GUARDED_IO_TRACE")
{-# NOINLINE traceEnabled #-}

trace :: String -> IO ()
trace s = when traceEnabled $
    if traceStderr then hPutStrLn stderr ("guarded: " ++ s) else traceEventIO ("guarded: " ++ s)

-- | GUARDED_IO_TRACE=stderr なら、eventlog の代わりに標準エラーへ出す(調査用)。
traceStderr :: Bool
traceStderr = unsafePerformIO ((== Just "stderr") <$> lookupEnv "GUARDED_IO_TRACE")
{-# NOINLINE traceStderr #-}

slotRef :: Dir -> Guard -> IORef Slot
slotRef DRead = gRead
slotRef DWrite = gWrite

sameWaiter :: Waiter -> Waiter -> Bool
sameWaiter a b = wVar a == wVar b

isStm :: Waiter -> Bool
isStm = maybe False (const True) . wTv

-- | Open で ready なら、起こす相手を列から取り出す。
--
-- 取り出すのは、STM の待ちの全員と、STM でない待ちの先頭の 1 つ(バトンを渡す相手)。
-- STM の待ちは、起きた後に操作を行うとは限らず、バトンを次に渡す保証が無いので、
-- 「先頭の 1 つ」には数えない。
popIfReady :: Slot -> (Slot, [Waiter])
popIfReady sl
    | slPhase sl == DOpen
    , slReady sl
    , not (null (slQueue sl)) =
        let (stms, ios) = partitionStm (slQueue sl)
         in case ios of
                [] -> (sl{slQueue = []}, stms)
                (w : ws) -> (sl{slQueue = ws}, stms ++ [w])
    | otherwise = (sl, [])
  where
    partitionStm = foldr (\w (a, b) -> if isStm w then (w : a, b) else (a, w : b)) ([], [])

-- | 起こす。ok が False なら「閉じられた」。
wakeWith :: Bool -> Guard -> Waiter -> IO ()
wakeWith ok g w = do
    -- 起こす側と、起こされる側の capability が違うかを、時刻の最下位ビットに入れて渡す。
    (wc, _) <- threadCapability (wThread w)
    (mc, _) <- threadCapability =<< myThreadId
    now <- getMonotonicTimeNSec
    writeIORef (wWokenAt w) ((now `div` 2) * 2 + (if wc /= mc then 1 else 0) + 2)
    _ <- tryPutMVar (wVar w) ()
    forM_ (wTv w) $ \tv -> atomically (writeTVar tv (if ok then 1 else 2))
    bump (cWakeups (mCounters (gMgr g)))

wake :: Guard -> Waiter -> IO ()
wake = wakeWith True

------------------------------------------------------------------------
-- Manager

-- | capability ごとに epoll を 1 つ作り、poller スレッドを 1 本ずつ起動する。threaded RTS が必要。
newManager :: IO Manager
newManager = do
    ncap <- max 1 <$> getNumCapabilities
    epfds <- replicateM ncap $ do
        epfd <- c_epoll_create
        when (epfd < 0) $
            ioError (userError ("guarded: epoll_create failed, errno " ++ show (negate epfd)))
        return epfd
    tbl <- newIORef M.empty
    nxt <- newCounter 1
    cs <-
        Counters
            <$> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> newCounter 0
            <*> replicateM (runMax + 1) (newCounter 0)
            <*> replicateM (runMax + 1) (newCounter 0)
            <*> (newIORef =<< getMonotonicTimeNSec)
    let mgr = Manager epfds tbl nxt cs
    forM_ (zip [0 ..] epfds) $ \(i, epfd) -> do
        tid <- forkOn i (pollerLoop mgr epfd)
        labelThread tid ("guarded-poller-" ++ show i)
    -- 計測用: GUARDED_IO_INJECT=毎秒の回数 で、空振りを人工的に起こす。
    _ <- withArrayLen epfds $ \n p -> c_inject_start p (fromIntegral n)
    return mgr

-- | プロセスに 1 つの Manager。
getSystemManager :: IO Manager
getSystemManager = readIORef systemManager

systemManager :: IORef Manager
systemManager = unsafePerformIO $ do
    mgr <- newManager
    -- 環境変数 GUARDED_IO_STATS にファイル名があれば、1 秒ごとに統計と待ちの一覧を書く。
    mpath <- lookupEnv "GUARDED_IO_STATS"
    forM_ mpath $ \path -> do
        tid <- forkIO $ forever $ do
            threadDelay 1000000
            r <- try $ do
                st <- managerStats mgr
                gs <- managerGuards mgr
                let waits =
                        [ (giFd g, d, wiThread w, wiNanos w `div` 1000000)
                        | g <- gs
                        , (d, ws) <- [(DRead, giReadWaiters g), (DWrite, giWriteWaiters g)]
                        , w <- ws
                        ]
                full <- maybe False (const True) <$> lookupEnv "GUARDED_IO_STATS_FULL"
                writeFile path (unlines (show st : ("waits=" ++ show (length waits)) : map show waits ++ (if full then map show gs else [])))
            case r of
                Left e -> hPutStrLn stderr ("guarded-stats: " ++ show (e :: SomeException))
                Right () -> return ()
        labelThread tid "guarded-stats"
    newIORef mgr
{-# NOINLINE systemManager #-}

maxEvents :: Int
maxEvents = 256

pollerLoop :: Manager -> CInt -> IO ()
pollerLoop mgr epfd =
    allocaArray maxEvents $ \cookies ->
        allocaArray maxEvents $ \flags ->
            forever $
                pollOnce cookies flags `catch` \e -> do
                    -- ここには来ない想定。来ても poller は止めない。
                    bump (cPollErrors cs)
                    hPutStrLn stderr ("guarded-poller: " ++ show (e :: SomeException))
                    threadDelay 10000
  where
    cs = mCounters mgr
    pollOnce cookies flags = do
        -- MIO と同じ回し方: まずブロックしない poll。空なら一度譲ってもう一度。
        -- それでも空の時だけ、safe な呼び出しでブロックする。
        n0 <- c_epoll_poll epfd cookies flags (fromIntegral maxEvents) 0
        (n, blocked) <-
            if n0 /= 0
                then return (n0, False)
                else do
                    yield
                    n1 <- c_epoll_poll epfd cookies flags (fromIntegral maxEvents) 0
                    if n1 /= 0
                        then return (n1, False)
                        else do
                            r <- c_epoll_wait epfd cookies flags (fromIntegral maxEvents) (-1)
                            return (r, True)
        wk0 <- readCounter (cWakeups cs)
        writeIORef (cLastPoll cs) =<< getMonotonicTimeNSec
        bump (cPolls cs)
        if n < 0
            then do
                bump (cPollErrors cs)
                trace ("poll-error errno=" ++ show (negate n))
                threadDelay 10000
            else forM_ [0 .. fromIntegral n - 1] $ \i -> do
                c <- peekElemOff cookies (i :: Int)
                f <- peekElemOff flags i
                bump (cEvents cs)
                mg <- M.lookup c <$> readIORef (mTable mgr)
                case mg of
                    Nothing -> do
                        bump (cStale cs)
                        trace ("stale-drop cookie=" ++ show c)
                    Just g -> do
                        w0 <- readCounter (cWakeups cs)
                        when (f `mod` 2 == 1) (notify g DRead)
                        when (f >= 2) (notify g DWrite)
                        -- この poller だけが数えるわけではないので、目安。
                        w1 <- readCounter (cWakeups cs)
                        when (w1 == w0) (bump (cEvEmpty cs))
                        -- 実験(ONESHOT): 通知で登録が止まった。まだ待ちが残っていれば戻す。
                        when oneshotEnabled (rearm False g)
        -- 計測用: poller が眠ってから起きたのか、眠らずに拾ったのか。誰かを起こしたか。
        -- 起床の数は、ほかのスレッドも増やすので、目安。
        wk1 <- readCounter (cWakeups cs)
        if blocked
            then bump (cPollBlk cs) >> when (wk1 == wk0) (bump (cPollBlkEmpty cs))
            else bump (cPollHot cs) >> when (wk1 == wk0) (bump (cPollHotEmpty cs))

-- | 通知を受けた。ready を立て、番号を進め、列の先頭を起こす。
notify :: Guard -> Dir -> IO ()
notify g dir = mask_ $ do
    (mw, run) <- modifyStrict (slotRef dir g) $ \sl ->
        let (sl', ws) = popIfReady sl{slReady = True, slTick = slTick sl + 1}
         in if null ws
                then (sl'{slEmptyRun = slEmptyRun sl + 1}, (ws, -1))
                else (sl'{slEmptyRun = 0}, (ws, slEmptyRun sl))
    let cs = mCounters (gMgr g)
    -- 計測用: 待ちを起こした時に、その前に空振りが何回続いていたかを数える。
    when (run >= 0) $
        bump ((if dir == DRead then cRunR cs else cRunW cs) !! min run runMax)
    case dir of
        DRead -> bump (cNotR cs) >> when (null mw) (bump (cNotREmpty cs))
        DWrite -> bump (cNotW cs) >> when (null mw) (bump (cNotWEmpty cs))
    forM_ mw $ \w -> do
        trace ("ready fd=" ++ show (gFd g) ++ " dir=" ++ show dir ++ " wake=" ++ show (wThread w))
        wake g w

------------------------------------------------------------------------
-- ガードの作成と close

-- | システムの Manager に、制約なしのガードを作る。
--
-- fd はノンブロッキングにしておくこと。fd の所有はガードに移り、'closeGuard' が閉じる。
newGuard :: Fd -> IO Guard
newGuard fd = do
    mgr <- getSystemManager
    newGuardWith mgr Shared Shared fd

-- | 読み側・書き側の制約を指定してガードを作る。
--
-- epoll への登録(ADD)は、ここで 1 回だけ行う。
newGuardWith :: Manager -> Sharing -> Sharing -> Fd -> IO Guard
newGuardWith mgr rsh wsh fd = mask_ $ do
    cookie <- addCounter (mNext mgr) 1
    rd <- newIORef (Slot DOpen 0 False 0 [] [] rsh 0)
    wr <- newIORef (Slot DOpen 0 False 0 [] [] wsh 0)
    cl <- newIORef NotClosing
    pending <- newCounter 2
    done <- newEmptyMVar
    -- 登録先は fd 番号で振り分ける。作ったスレッド(accept するスレッドなど)の capability に
    -- 寄せると、1 本の poller に集中する。
    let ep = mEpfds mgr !! (fromIntegral fd `mod` length (mEpfds mgr))
    home <- newIORef ep
    lock <- newIORef False
    let g = Guard fd cookie rd wr cl pending done mgr home lock
    -- 先に表へ入れる。ADD の直後に届く通知を poller が引けるように。
    modifyStrict (mTable mgr) $ \m -> (M.insert cookie g m, ())
    r <- timedCtl mgr ep opAdd fd cookie
    if r < 0
        then do
            modifyStrict (mTable mgr) $ \m -> (M.delete cookie m, ())
            bump (cCtlErrors (mCounters mgr))
            trace ("register-failed fd=" ++ show fd ++ " errno=" ++ show (negate r))
            throwIO (GuardRegisterFailed fd (fromIntegral (negate r)))
        else do
            trace ("new fd=" ++ show fd ++ " cookie=" ++ show cookie)
            return g

timedCtl :: Manager -> CInt -> CInt -> Fd -> Word64 -> IO CInt
timedCtl mgr ep op (Fd fd) cookie = do
    t0 <- getMonotonicTimeNSec
    r <- c_epoll_ctl ep op fd cookie
    t1 <- getMonotonicTimeNSec
    maxCounter (cCtlMaxNs (mCounters mgr)) (t1 - t0)
    return r

guardFd :: Guard -> Fd
guardFd = gFd

-- | ガードを閉じる。
--
-- 1. Closing にする。以後の新しい操作は 'GuardClosed' になる。
-- 2. 待っているスレッドをすべて起こす('GuardClosed' で戻る)。
-- 3. 保持が 0 になった時点で、DEL と close(2) を実行する。実行するのは、
--    最後に保持を手放したスレッド(保持が無ければ、このスレッド)。
--
-- close(2) の完了まで待つ。待ちの間に非同期例外を受けた場合も、close は完了する。
-- 2 回目以降の呼び出しは、完了を待つだけ。
closeGuard :: Guard -> IO ()
closeGuard = closeGuardWith (\(Fd fd) -> void (c_close fd))

-- | epoll の登録を消すが、fd は閉じない。fd を別の仕組み('System.IO.Handle' など)に渡す時に使う。
detachGuard :: Guard -> IO ()
detachGuard = closeGuardWith (\_ -> return ())

-- | fd を閉じるアクションを指定して、ガードを閉じる。
--
-- アクションは、待ちと保持がすべて無くなり、epoll の登録を消した後に、ちょうど 1 回実行される。
-- アクションが例外を投げた場合は、最初に close を呼んだスレッドに伝える。
closeGuardWith :: (Fd -> IO ()) -> Guard -> IO ()
closeGuardWith act g = mask_ $ do
    -- close を始めるのは 1 スレッドだけ。
    first <- modifyStrict (gClose g) $ \c -> case c of
        NotClosing -> (CloseRequested (act (gFd g)), True)
        _ -> (c, False)
    when first $ do
        closeDir DRead
        closeDir DWrite
    -- 自分が後始末を実行しなかった場合は、ここで、実行したスレッドからの合図を待つ。
    res <- readMVar (gClosed g)
    when first $ either throwIO return res
  where
    -- その向きを閉じ始める。待ちを全員起こす。保持が無ければ、その向きは済み。
    closeDir dir = do
        (ws, drained) <- modifyStrict (slotRef dir g) $ \sl ->
            case slPhase sl of
                DOpen ->
                    let d = slRefs sl == 0
                     in (sl{slPhase = if d then DDrained else DClosing, slQueue = []}, (slQueue sl, d))
                _ -> (sl, ([], False))
        trace
            ( "close-begin fd="
                ++ show (gFd g)
                ++ " dir="
                ++ show dir
                ++ " waiters="
                ++ show (map wThread ws)
            )
        mapM_ (wakeWith False g) ws
        when drained (dirDrained g)

-- | 1 つの向きの保持が無くなった。両方の向きが済んだら、後始末をする。
-- 向きごとに 1 回だけ呼ばれる(DDrained への遷移を、状態の更新と同時に行うため)。
dirDrained :: Guard -> IO ()
dirDrained g = do
    old <- addCounter (gPending g) maxBound -- 1 減らす
    when (old == 1) (finalize g)

-- | DEL と close アクション。両方の向きの保持が無くなった時に、ちょうど 1 回だけ呼ばれる。
finalize :: Guard -> IO ()
finalize g = do
    let mgr = gMgr g
        Fd fd = gFd g
    -- DEL は gLock の下で行い、登録先を「なし」にする。poller の 'rearm' は保持を持たないので、
    -- こうしないと、DEL や close(2) の後に、同じ fd 番号へ MOD を出しうる(モデル 5)。
    lockGuard g
    ep <- readIORef (gHome g)
    r <- timedCtl mgr ep opDel (gFd g) 0
    writeIORef (gHome g) noHome
    writeIORef (gLock g) False
    when (r < 0) $ do
        -- 失敗しても無害(世代番号で古い通知は捨てる)。数えるだけ。
        bump (cCtlErrors (mCounters mgr))
        trace ("del-error fd=" ++ show fd ++ " errno=" ++ show (negate r))
    c <- readIORef (gClose g)
    cr <- case c of
        CloseRequested act -> try act
        _ -> return (Right ())
    modifyStrict (mTable mgr) $ \m -> (M.delete (gCookie g) m, ())
    writeIORef (gClose g) CloseDone
    trace ("closed fd=" ++ show fd ++ " cookie=" ++ show (gCookie g))
    void (tryPutMVar (gClosed g) cr)

-- | その向きの保持を 1 つ取る(待ち枠には入らない)。閉じていれば False。
acquireRef :: Dir -> Guard -> IO Bool
acquireRef dir g = modifyStrict (slotRef dir g) $ \sl ->
    if slPhase sl /= DOpen then (sl, False) else (sl{slRefs = slRefs sl + 1}, True)

-- | 'acquireRef' の保持を手放す。
releaseRef :: Dir -> Guard -> IO ()
releaseRef dir g = do
    drained <- modifyStrict (slotRef dir g) (dropRef id)
    when drained (dirDrained g)

-- | 保持を 1 つ減らす。close が始まっていて 0 になったら、その向きは済み(True を返す)。
dropRef :: (Slot -> Slot) -> Slot -> (Slot, Bool)
dropRef f sl0 =
    let sl = f sl0
        refs = slRefs sl - 1
        d = slPhase sl == DClosing && refs == 0
     in (sl{slRefs = refs, slPhase = if d then DDrained else slPhase sl}, d)

-- | 登録先の移動は、環境変数 GUARDED_IO_MIGRATE=0 で止められる(比較用)。
migrateEnabled :: Bool
migrateEnabled = unsafePerformIO ((/= Just "0") <$> lookupEnv "GUARDED_IO_MIGRATE")
{-# NOINLINE migrateEnabled #-}

-- | 実験用: GUARDED_IO_ONESHOT=1 で、通知を 1 回受けたら登録を止める形にする。
-- 誰も待っていない間の通知(空振り)を無くす代わりに、待ちのたびに MOD が 1 回要る。
oneshotEnabled :: Bool
oneshotEnabled = unsafePerformIO ((== Just "1") <$> lookupEnv "GUARDED_IO_ONESHOT")
{-# NOINLINE oneshotEnabled #-}

-- | 実験(ONESHOT): 登録を戻す。待ちの列に入った後のスレッドと、通知を配った後の poller が呼ぶ。
--
-- 登録するのは、待ちがいる向きだけ(待ちのいない向きを入れると、書ける通知が出続ける)。
-- 向きの読み取りと MOD を 'gLock' の下で行うので、後から MOD する側が、必ず先の側の待ちも見る。
-- MOD は、その時点で ready なら通知を出す。
--
-- 後始末('finalize')が登録を消した後は、何もしない。poller は保持を持たずに呼ぶので、
-- この確認が無いと、閉じた fd 番号(再利用されているかもしれない)に MOD を出しうる。
rearm :: Bool -> Guard -> IO ()
rearm force g = do
    lockGuard g
    home <- readIORef (gHome g)
    r <- readIORef (gRead g)
    w <- readIORef (gWrite g)
    let dirs = (if null (slQueue r) then 0 else 1) + (if null (slQueue w) then 0 else 2) :: CInt
    when (home /= noHome && (dirs /= 0 || force)) $ do
        tr0 <- getMonotonicTimeNSec
        rc <- c_epoll_ctl_dirs home opMod (fromIntegral (gFd g)) (gCookie g) (dirs + 4)
        tr1 <- getMonotonicTimeNSec
        let cs = mCounters (gMgr g)
        _ <- addCounter (cRearmNs cs) (tr1 - tr0)
        bump (cRearmN cs)
        when (rc < 0) $ do
            -- ここには来ない想定(登録は、作成から後始末まで存在する)。
            bump (cCtlErrors cs)
            trace ("rearm-error fd=" ++ show (gFd g) ++ " errno=" ++ show (negate rc))
    writeIORef (gLock g) False

-- | 登録先が無い(後始末で DEL した後)ことを表す値。
noHome :: CInt
noHome = -1

-- | 'gLock' を取る。持っている側はすぐ放すので、譲りながら待つ。
lockGuard :: Guard -> IO ()
lockGuard g = do
    got <- modifyStrict (gLock g) $ \l -> (True, not l)
    unless got (yield >> lockGuard g)

-- | 待ちに入ったスレッドが呼ぶ。登録先が自分の capability の epoll でなければ、移す。
--
-- 呼ぶスレッドは保持を持っているので、後始末(finalize)とは重ならない。
-- 移動は DEL → ADD。ADD は、その時点で ready なら通知を出すので、間に起きた変化は失われない。
-- 古い epoll から取り出し済みの通知は、世代番号が同じなので、そのまま有効。
migrateHome :: Guard -> IO ()
migrateHome g = do
    let mgr = gMgr g
    (cap, _) <- threadCapability =<< myThreadId
    let mine = mEpfds mgr !! (cap `mod` length (mEpfds mgr))
    home <- readIORef (gHome g)
    when (home /= mine) $ do
        got <- modifyStrict (gLock g) $ \l -> (True, not l)
        -- ロックが取れなければ、ほかのスレッドが移している最中。今回は移さない。
        when got $ do
            cur <- readIORef (gHome g)
            when (cur /= mine) $ do
                tm0 <- getMonotonicTimeNSec
                _ <- timedCtl mgr cur opDel (gFd g) 0
                r <- timedCtl mgr mine opAdd (gFd g) (gCookie g)
                tm1 <- getMonotonicTimeNSec
                _ <- addCounter (cMigrateNs (mCounters mgr)) (tm1 - tm0)
                if r < 0
                    then do
                        -- 移せなかった。元の epoll に登録し直す。
                        bump (cCtlErrors (mCounters mgr))
                        void (timedCtl mgr cur opAdd (gFd g) (gCookie g))
                    else do
                        writeIORef (gHome g) mine
                        bump (cMigrations (mCounters mgr))
            writeIORef (gLock g) False

dirBit :: Dir -> CInt
dirBit DRead = 1
dirBit DWrite = 2

------------------------------------------------------------------------
-- 待ち

data Enter = EnterOk !Word64 | EnterClosed | EnterBusy

data AfterEagain = AClosed | ARetry !Word64 | AWait

-- | 読める状態になるまで待ちながら、操作を実行する。
--
-- 操作は 'Nothing' を返すと「EAGAIN だった」の意味で、待ってからやり直す。
-- 待つのは必ず EAGAIN の後で、利用者が待ちを直接呼ぶことはない。
withReadReady :: Guard -> (Fd -> IO (Maybe a)) -> IO a
withReadReady = withReady DRead

-- | 書ける状態になるまで待ちながら、操作を実行する。
withWriteReady :: Guard -> (Fd -> IO (Maybe a)) -> IO a
withWriteReady = withReady DWrite

withReady :: Dir -> Guard -> (Fd -> IO (Maybe a)) -> IO a
withReady dir g tryOp = mask $ \restore -> do
    me <- myThreadId
    let st = slotRef dir g
        fd = gFd g
        cs = mCounters (gMgr g)
        -- 保持者の記録は、待ちに入る時に付ける。待たずに終わる操作では付けない。
        dropMe sl = case slHolders sl of
            [] -> sl
            hs -> sl{slHolders = dropHolder me hs}

        release = do
            drained <- modifyStrict st (dropRef dropMe)
            when drained (dirDrained g)

        -- 成功した後の始末。「ready が立っていれば次を起こす」と「保持を手放す」を、1 回の更新で行う。
        finishOk = do
            (ws, drained) <- modifyStrict st $ \sl ->
                let (sl1, ws) = popIfReady sl
                    (sl2, d) = dropRef dropMe sl1
                 in (sl2, (ws, d))
            forM_ ws $ \w -> bump (cBaton cs) >> wake g w
            when drained (dirDrained g)

        -- ready が立っていれば、次のスレッドを起こす。
        passBaton = do
            mw <- modifyStrict st popIfReady
            forM_ mw $ \w -> bump (cBaton cs) >> wake g w

        -- 待ちを取り消す。列にいなければ、すでに起こされている(バトンを持っている)。
        cancelWait w = do
            mw <- modifyStrict st $ \sl ->
                if any (sameWaiter w) (slQueue sl)
                    then (sl{slQueue = filter (not . sameWaiter w) (slQueue sl)}, [])
                    else popIfReady sl
            trace ("cancel fd=" ++ show fd ++ " dir=" ++ show dir ++ " thread=" ++ show me)
            forM_ mw $ \w' -> bump (cBaton cs) >> wake g w'

        closedErr = release >> throwIO (GuardClosed fd)

        -- tick は、tryOp の前に読んだ通知の番号。
        loop baton tick = do
            mr <- restore (tryOp fd) `onException` (when baton passBaton >> release)
            case mr of
                Just a -> finishOk >> return a
                Nothing -> do
                    when baton (bump (cSpurious cs))
                    now <- getMonotonicTimeNSec
                    var <- newEmptyMVar
                    woken <- newIORef 0
                    let w = Waiter me now var woken Nothing
                    d <- modifyStrict st $ \sl ->
                        let q = if baton then w : slQueue sl else slQueue sl ++ [w]
                         in if slPhase sl /= DOpen
                                then (sl, AClosed)
                                else
                                    if slTick sl /= tick
                                        then (sl, ARetry (slTick sl))
                                        else
                                            ( sl
                                                { slReady = False
                                                , slQueue = q
                                                , slHolders =
                                                    if any ((== me) . hThread) (slHolders sl)
                                                        then slHolders sl
                                                        else Holder me now : slHolders sl
                                                }
                                            , AWait
                                            )
                    case d of
                        AClosed -> closedErr
                        ARetry tick' -> loop baton tick'
                        AWait -> do
                            trace ("wait fd=" ++ show fd ++ " dir=" ++ show dir ++ " thread=" ++ show me)
                            -- 登録先の poller を、このスレッドの capability のものに寄せる。
                            -- capability をまたぐ起床は遅い。
                            when migrateEnabled (migrateHome g)
                            when oneshotEnabled (rearm False g)
                            restore (takeMVar var) `onException` (cancelWait w >> release)
                            t1 <- getMonotonicTimeNSec
                            tw <- readIORef woken
                            when (tw /= 0) $ do
                                let lat = t1 - min t1 tw
                                _ <- addCounter (cWakeLatNs cs) lat
                                bump (cWakeLatN cs)
                                if odd tw
                                    then addCounter (cWakeCrossNs cs) lat >> bump (cWakeCrossN cs)
                                    else addCounter (cWakeLocalNs cs) lat >> bump (cWakeLocalN cs)
                            sl <- readIORef st
                            if slPhase sl /= DOpen then closedErr else loop True (slTick sl)

    -- 保持を取る。同時に、通知の番号も読む。
    e <- modifyStrict st $ \sl ->
        if slPhase sl /= DOpen
            then (sl, EnterClosed)
            else
                if slSharing sl == Single && slRefs sl > 0
                    then (sl, EnterBusy)
                    else (sl{slRefs = slRefs sl + 1}, EnterOk (slTick sl))
    case e of
        EnterClosed -> throwIO (GuardClosed fd)
        EnterBusy -> do
            trace ("busy fd=" ++ show fd ++ " dir=" ++ show dir ++ " thread=" ++ show me)
            throwIO (GuardBusy fd dir)
        EnterOk tick -> loop False tick

-- | その向きで ready になるまで待つ(level の意味。すでに ready なら、すぐ戻る)。
--
-- connect の完了待ちのように、「EAGAIN を見た操作」をやり直せない場合に使う。
-- ready かどうかは poll(2) で確かめるので、待つ前に 1 回システムコールがかかる。
guardWait :: Dir -> Guard -> IO ()
guardWait dir g = withReady dir g $ \(Fd fd) -> do
    r <- c_poll fd (dirBit dir)
    return (if r /= 0 then Just () else Nothing)

-- | その向きで ready になるまで待つ STM のアクションと、取り消しのアクションを返す。
--
-- 'GHC.Conc.threadWaitReadSTM' に当たる。level の意味で、登録の時点で ready なら、
-- STM のアクションはすぐ成功する。close されると、STM のアクションは 'GuardClosed' を投げる。
-- 取り消しは、何度呼んでもよい。
guardWaitSTM :: Dir -> Guard -> IO (STM (), IO ())
guardWaitSTM dir g = mask_ $ do
    me <- myThreadId
    now <- getMonotonicTimeNSec
    tv <- newTVarIO 0
    var <- newEmptyMVar
    woken <- newIORef 0
    let st = slotRef dir g
        Fd fd = gFd g
        w = Waiter me now var woken (Just tv)
        loop = do
            tick <- slTick <$> readIORef st
            r <- c_poll fd (dirBit dir)
            again <- modifyStrict st $ \sl ->
                if slPhase sl /= DOpen
                    then (sl, Just (2 :: Int))
                    else
                        if r /= 0
                            then (sl, Just 1)
                            else
                                if slTick sl /= tick
                                    then (sl, Nothing)
                                    else (sl{slReady = False, slQueue = slQueue sl ++ [w]}, Just 0)
            case again of
                Nothing -> loop
                Just 0 -> when oneshotEnabled (rearm False g)
                Just v -> atomically (writeTVar tv v)
    ok <- acquireRef dir g
    unless ok $ throwIO (GuardClosed (gFd g))
    loop
    releaseRef dir g
    let waitAction = do
            v <- readTVar tv
            case v of
                0 -> retry
                1 -> return ()
                _ -> throwSTM (GuardClosed (gFd g))
        cancel =
            mask_ $
                modifyStrict st $ \sl ->
                    (sl{slQueue = filter (not . sameWaiter w) (slQueue sl)}, ())
    return (waitAction, cancel)

dropHolder :: ThreadId -> [Holder] -> [Holder]
dropHolder _ [] = []
dropHolder t (h : hs)
    | hThread h == t = hs
    | otherwise = h : dropHolder t hs

------------------------------------------------------------------------
-- 状態の取得

-- | スレッドと、その状態になってからの経過時間(ナノ秒)。
data WaitInfo = WaitInfo
    { wiThread :: !ThreadId
    , wiNanos :: !Word64
    }
    deriving (Show)

data GuardInfo = GuardInfo
    { giFd :: !Fd
    , giCookie :: !Word64
    , giPhase :: !Phase
    , giRefs :: !Int
    , giReadReady :: !Bool
    , giWriteReady :: !Bool
    , giReadWaiters :: ![WaitInfo]
    -- ^ 読める状態を待っているスレッド(先頭から順)
    , giWriteWaiters :: ![WaitInfo]
    , giReadHolders :: ![WaitInfo]
    -- ^ 読みの操作の途中で、待ちに入ったことのあるスレッド。待たずに終わる操作は載らない
    , giWriteHolders :: ![WaitInfo]
    }
    deriving (Show)

data ManagerStats = ManagerStats
    { msGuards :: !Int
    , msPolls :: !Word64
    -- ^ epoll_wait から戻った回数
    , msEvents :: !Word64
    , msStaleDrops :: !Word64
    -- ^ 世代番号が合わずに捨てた通知
    , msWakeups :: !Word64
    , msSpuriousWakeups :: !Word64
    -- ^ 起こされたが EAGAIN だった回数
    , msBatonPasses :: !Word64
    , msCtlErrors :: !Word64
    , msCtlMaxNanos :: !Word64
    -- ^ epoll_ctl の最長の所要時間
    , msPollErrors :: !Word64
    , msWakeLatencyAvgNanos :: !Word64
    -- ^ 起こされてから、待っていたスレッドが動き出すまでの時間の平均
    , msWakeLatencyCount :: !Word64
    , msMigrations :: !Word64
    -- ^ 登録先の epoll を移した回数
    , msNotifyRead :: !Word64
    , msNotifyReadEmpty :: !Word64
    , msNotifyWrite :: !Word64
    , msNotifyWriteEmpty :: !Word64
    , msEventsNoWake :: !Word64
    , msWakeLocalCount :: !Word64
    , msWakeLocalNanos :: !Word64
    , msWakeCrossCount :: !Word64
    , msWakeCrossNanos :: !Word64
    , msMigrateNanos :: !Word64
    , msRearmCount :: !Word64
    , msRearmNanos :: !Word64
    , msPollBlocked :: !Word64
    , msPollBlockedEmpty :: !Word64
    , msPollHot :: !Word64
    , msPollHotEmpty :: !Word64
    , msReadRunHist :: ![Word64]
    -- ^ 読みで待ちを起こした時に、その前に空振りが何回続いていたかの度数分布(0〜64 回、最後は 64 回以上)
    , msWriteRunHist :: ![Word64]
    , msSinceLastPollNanos :: !Word64
    -- ^ poller が最後に epoll_wait から戻ってからの時間
    }
    deriving (Show)

guardInfo :: Guard -> IO GuardInfo
guardInfo g = do
    rd <- readIORef (gRead g)
    wr <- readIORef (gWrite g)
    cl <- readIORef (gClose g)
    now <- getMonotonicTimeNSec
    let wi t s = WaitInfo t (now - min now s)
        ws sl = [wi (wThread w) (wSince w) | w <- slQueue sl]
        hs sl = [wi (hThread h) (hSince h) | h <- slHolders sl]
        phase = case cl of
            NotClosing -> Open
            CloseDone -> Closed
            CloseRequested _
                | slPhase rd == DDrained && slPhase wr == DDrained -> Finalizing
                | otherwise -> Closing
    return
        GuardInfo
            { giFd = gFd g
            , giCookie = gCookie g
            , giPhase = phase
            , giRefs = slRefs rd + slRefs wr
            , giReadReady = slReady rd
            , giWriteReady = slReady wr
            , giReadWaiters = ws rd
            , giWriteWaiters = ws wr
            , giReadHolders = hs rd
            , giWriteHolders = hs wr
            }

-- | Manager に登録されている、すべてのガードの状態。
managerGuards :: Manager -> IO [GuardInfo]
managerGuards mgr = readIORef (mTable mgr) >>= mapM guardInfo . M.elems

-- | fd 番号を指定して、ガードの状態を引く。
lookupFd :: Manager -> Fd -> IO [GuardInfo]
lookupFd mgr fd = filter ((== fd) . giFd) <$> managerGuards mgr

managerStats :: Manager -> IO ManagerStats
managerStats mgr = do
    let cs = mCounters mgr
    n <- M.size <$> readIORef (mTable mgr)
    now <- getMonotonicTimeNSec
    lastPoll <- readIORef (cLastPoll cs)
    let avg a k = if k == 0 then 0 else a `div` k
    ManagerStats n
        <$> readCounter (cPolls cs)
        <*> readCounter (cEvents cs)
        <*> readCounter (cStale cs)
        <*> readCounter (cWakeups cs)
        <*> readCounter (cSpurious cs)
        <*> readCounter (cBaton cs)
        <*> readCounter (cCtlErrors cs)
        <*> readCounter (cCtlMaxNs cs)
        <*> readCounter (cPollErrors cs)
        <*> (avg <$> readCounter (cWakeLatNs cs) <*> readCounter (cWakeLatN cs))
        <*> readCounter (cWakeLatN cs)
        <*> readCounter (cMigrations cs)
        <*> readCounter (cNotR cs)
        <*> readCounter (cNotREmpty cs)
        <*> readCounter (cNotW cs)
        <*> readCounter (cNotWEmpty cs)
        <*> readCounter (cEvEmpty cs)
        <*> readCounter (cWakeLocalN cs)
        <*> readCounter (cWakeLocalNs cs)
        <*> readCounter (cWakeCrossN cs)
        <*> readCounter (cWakeCrossNs cs)
        <*> readCounter (cMigrateNs cs)
        <*> readCounter (cRearmN cs)
        <*> readCounter (cRearmNs cs)
        <*> readCounter (cPollBlk cs)
        <*> readCounter (cPollBlkEmpty cs)
        <*> readCounter (cPollHot cs)
        <*> readCounter (cPollHotEmpty cs)
        <*> mapM readCounter (cRunR cs)
        <*> mapM readCounter (cRunW cs)
        <*> pure (now - min now lastPoll)
