{-# LANGUAGE BangPatterns #-}

-- | 生の fd の API との互換層('GHC.Conc' の同名の関数の置き換え)。
--
-- 設計は DESIGN-guarded-eventmanager.md の 5 節と 9.4 節(モデル 3)に対応する。
-- この層は、待ちの間だけ存在する「一時的なガード」だけを扱う。
-- "System.IO.Guarded.Core" の明示的なガードとは、まだ統合していない(別の epoll を持つ)。
--
-- * 待ち: エントリが無ければ作って ADD、有効なら参加して MOD。最後の待ちが抜ける時に DEL。
-- * 'closeFdWith': 待ちがあれば全員をエラーで起こし、最後に抜けたスレッドが
--   DEL と close アクションを実行する。待ちが無ければ、墓標のエントリを置いて、その場で実行する。
-- * 登録中・撤去中のエントリには参加せず、終わるのを待つ。
-- * 'mask' の区間にあるのは、原子的な更新、'tryPutMVar'、unsafe な FFI だけ。
--   例外は、利用者の close アクションの中だけ。
module System.IO.Guarded.Compat
    ( threadWaitRead
    , threadWaitWrite
    , threadWaitReadSTM
    , threadWaitWriteSTM
    , closeFdWith

      -- * 状態の取得
    , CompatWait (..)
    , CompatStats (..)
    , compatWaits
    , compatStats
    , compatDump
    ) where

import Control.Concurrent hiding (threadWaitRead, threadWaitReadSTM, threadWaitWrite, threadWaitWriteSTM)
import Control.Concurrent.STM
import Control.Exception
import Control.Monad
import Data.Array
import Data.Bits
import Data.IORef
import qualified Data.IntMap.Strict as IM
import Data.List (partition)
import Data.Word
import Debug.Trace (traceEventIO)
import Foreign.C.Error (Errno (..), eBADF, errnoToIOError)
import Foreign.C.Types
import Foreign.Marshal.Array
import Foreign.Ptr
import Foreign.Storable (peekElemOff)
import GHC.Clock (getMonotonicTimeNSec)
import GHC.Conc (labelThread)
import System.Environment (lookupEnv)
import System.IO
import System.IO.Unsafe (unsafePerformIO)

import System.IO.Guarded.Atomic
import System.Posix.Types (Fd (..))

foreign import ccall unsafe "hs_guarded_epoll_create"
    c_epoll_create :: IO CInt

foreign import ccall unsafe "hs_guarded_epoll_ctl_dirs"
    c_epoll_ctl :: CInt -> CInt -> CInt -> Word64 -> CInt -> IO CInt

foreign import ccall safe "hs_guarded_epoll_wait"
    c_epoll_wait :: CInt -> Ptr Word64 -> Ptr Word32 -> CInt -> CInt -> IO CInt

-- timeout 0 でだけ呼ぶ(ブロックしない)。
foreign import ccall unsafe "hs_guarded_epoll_wait"
    c_epoll_poll :: CInt -> Ptr Word64 -> Ptr Word32 -> CInt -> CInt -> IO CInt

opAdd, opMod, opDel :: CInt
opAdd = 0
opMod = 1
opDel = 2

eNOENT, eEXIST :: CInt
eNOENT = 2
eEXIST = 17

------------------------------------------------------------------------
-- 型

data Dir = DRead | DWrite
    deriving (Eq, Show)

dirBit :: Dir -> CInt
dirBit DRead = 1
dirBit DWrite = 2

data Phase
    = -- | 登録中(ADD の前後)
      PReg
    | -- | 有効
      POpen
    | -- | closeFdWith が始まった。待ちが抜けるのを待っている
      PClosing
    | -- | 撤去中(DEL → 外す)
      PRetire
    | -- | 撤去中(DEL → close アクション → 外す)
      PFinal
    deriving (Eq, Show)

data Waiter = Waiter
    { wKey :: !Word64
    , wThread :: !ThreadId
    , wSince :: !Word64
    , wWake :: !(Bool -> IO ())
    -- ^ True: ready、False: 閉じられた。ブロックしない
    , wLeft :: !(Maybe (IORef Bool))
    -- ^ STM の待ちだけが持つ。起こした側が、代わりに保持を手放す
    }

data CloseReq = CloseReq
    { crAction :: !(IO ())
    , crDone :: !(MVar (Either SomeException ()))
    }

data Entry = Entry
    { eGen :: !Word64
    , ePhase :: !Phase
    , eRefs :: !Int
    , eRd :: ![Waiter]
    , eWr :: ![Waiter]
    , eClose :: !(Maybe CloseReq)
    , eEp :: !CInt
    -- ^ 登録先の epoll(作ったスレッドの capability のもの)
    , eReady :: !(MVar ())
    -- ^ 登録中が終わった
    , eGone :: !(MVar ())
    -- ^ テーブルから外れた
    }

data Mgr = Mgr
    { mEpfds :: !(Array Int CInt)
    -- ^ capability ごとに 1 つ
    , mStripes :: !(Array Int (IORef (IM.IntMap Entry)))
    , mNext :: !Counter
    , mStats :: !(Array Int Counter)
    , mTrace :: !Bool
    }

nStripes :: Int
nStripes = 64

stripe :: Mgr -> Fd -> IORef (IM.IntMap Entry)
stripe m (Fd fd) = mStripes m ! (fromIntegral fd .&. (nStripes - 1))

fdKey :: Fd -> Int
fdKey (Fd fd) = fromIntegral fd

-- cookie = 世代番号(上位 32 ビット)と fd(下位 32 ビット)
cookieOf :: Entry -> Fd -> Word64
cookieOf e (Fd fd) = (eGen e `shiftL` 32) .|. fromIntegral (fromIntegral fd :: Word32)

-- 統計の添字
sWaits, sAdds, sMods, sDels, sEvents, sStale, sCtlErr, sCloseWait, sCloseIdle, sStmWaits, sReAdd, sPolls, sBlocks :: Int
sWaits = 0
sAdds = 1
sMods = 2
sDels = 3
sEvents = 4
sStale = 5
sCtlErr = 6
sCloseWait = 7
sCloseIdle = 8
sStmWaits = 9
sReAdd = 10
sPolls = 11
sBlocks = 12

bump :: Mgr -> Int -> IO ()
bump m i = incrCounter (mStats m ! i)

trace :: Mgr -> String -> IO ()
trace m s = when (mTrace m) $ traceEventIO ("guarded-compat: " ++ s)

------------------------------------------------------------------------
-- Manager

theMgr :: Mgr
theMgr = unsafePerformIO $ do
    ncap <- max 1 <$> getNumCapabilities
    epfds <- replicateM ncap $ do
        epfd <- c_epoll_create
        when (epfd < 0) $
            ioError (userError ("guarded-compat: epoll_create failed, errno " ++ show (negate epfd)))
        return epfd
    ss <- replicateM nStripes (newIORef IM.empty)
    nxt <- newCounter 1
    st <- replicateM 13 (newCounter 0)
    tr <- maybe False (const True) <$> lookupEnv "GUARDED_IO_TRACE"
    let m =
            Mgr
                (listArray (0, ncap - 1) epfds)
                (listArray (0, nStripes - 1) ss)
                nxt
                (listArray (0, 12) st)
                tr
    forM_ (zip [0 ..] epfds) $ \(i, epfd) -> do
        tid <- forkOn i (pollerLoop m epfd)
        labelThread tid ("guarded-compat-poller-" ++ show i)
    mpath <- lookupEnv "GUARDED_IO_STATS"
    forM_ mpath $ \path -> do
        t2 <- forkIO (statsLoop path)
        labelThread t2 "guarded-compat-stats"
    return m
{-# NOINLINE theMgr #-}

-- | いまのスレッドの capability に対応する epoll。
myEpfd :: Mgr -> IO CInt
myEpfd m = do
    (c, _) <- threadCapability =<< myThreadId
    let (_, hi) = bounds (mEpfds m)
    return (mEpfds m ! (c `mod` (hi + 1)))

pollerLoop :: Mgr -> CInt -> IO ()
pollerLoop m epfd =
    allocaArray maxEvents $ \cookies ->
        allocaArray maxEvents $ \flags ->
            forever $
                pollOnce cookies flags `catch` \e -> do
                    hPutStrLn stderr ("guarded-compat-poller: " ++ show (e :: SomeException))
                    threadDelay 10000
  where
    maxEvents = 256 :: Int
    -- ブロックする前に、譲りながら poll し直す回数。既定の 1 は MIO と同じ。
    -- 環境変数 GUARDED_IO_SPIN で増やせる(実験用)。
    spinCount = maybe 1 read (unsafePerformIO (lookupEnv "GUARDED_IO_SPIN")) :: Int
    spin cookies flags k = do
        n0 <- c_epoll_poll epfd cookies flags (fromIntegral maxEvents) 0
        if n0 /= 0
            then return n0
            else
                if k <= 0
                    then bump m sBlocks >> c_epoll_wait epfd cookies flags (fromIntegral maxEvents) (-1)
                    else yield >> spin cookies flags (k - 1)
    pollOnce cookies flags = do
        -- MIO と同じ回し方: まずブロックしない poll。空なら一度譲ってもう一度。
        -- それでも空の時だけ、safe な呼び出しでブロックする。
        n <- spin cookies flags spinCount
        bump m sPolls
        if n < 0
            then do
                hPutStrLn stderr ("guarded-compat-poller: epoll_wait errno " ++ show (negate n))
                threadDelay 10000
            else forM_ [0 .. fromIntegral n - 1] $ \i -> do
                c <- peekElemOff cookies (i :: Int)
                f <- peekElemOff flags i
                bump m sEvents
                mask_ (notify m c f)

-- | 通知を配る。世代番号が合えば、その向きで待っている全員を起こす(登録中でも起こす)。
notify :: Mgr -> Word64 -> Word32 -> IO ()
notify m c f = do
    let fd = Fd (fromIntegral (fromIntegral c :: Word32))
        gen = c `shiftR` 32
        rd = f .&. 1 /= 0
        wr = f .&. 2 /= 0
    mws <- modifyStrict (stripe m fd) $ \tbl ->
        case IM.lookup (fdKey fd) tbl of
            Just e
                | eGen e == gen ->
                    let ws = (if rd then eRd e else []) ++ (if wr then eWr e else [])
                        e' = e{eRd = if rd then [] else eRd e, eWr = if wr then [] else eWr e}
                     in (IM.insert (fdKey fd) e' tbl, Just ws)
            _ -> (tbl, Nothing)
    case mws of
        Nothing -> bump m sStale >> trace m ("stale-drop fd=" ++ show fd ++ " gen=" ++ show gen)
        Just ws -> wakeAll m fd True True ws

-- | 起こす。STM の待ちは、起こした側が保持を手放す。
wakeAll :: Mgr -> Fd -> Bool -> Bool -> [Waiter] -> IO ()
wakeAll m fd ok inPoller ws = forM_ ws $ \w -> do
    wWake w ok
    forM_ (wLeft w) $ \_ -> leave m fd inPoller w

------------------------------------------------------------------------
-- 待ち

data Enter
    = Created Entry
    | Joined Entry
    | EnterClosed
    | WaitFor (MVar ())

newWaiter :: Mgr -> (Bool -> IO ()) -> Bool -> IO Waiter
newWaiter m wk stm = do
    k <- addCounter (mNext m) 1
    me <- myThreadId
    now <- getMonotonicTimeNSec
    lf <- if stm then Just <$> newIORef False else return Nothing
    return (Waiter k me now wk lf)

errnoErr :: String -> CInt -> IOError
errnoErr name rc = errnoToIOError name (Errno (negate rc)) Nothing Nothing

badFd :: String -> IOError
badFd name = errnoToIOError name eBADF Nothing Nothing

-- | 待ちを登録する。戻った時点で、待ちは列に入っていて、epoll への登録も済んでいる。
-- 'mask' の中で呼ぶ。restore は、登録中・撤去中のエントリを待つ時だけ使う。
register :: Mgr -> String -> Dir -> Fd -> Waiter -> (IO () -> IO ()) -> IO ()
register m name dir fd w restore = loop
  where
    ref = stripe m fd
    key = fdKey fd
    addW e = case dir of
        DRead -> e{eRd = eRd e ++ [w]}
        DWrite -> e{eWr = eWr e ++ [w]}
    loop = do
        ready <- newEmptyMVar
        gone <- newEmptyMVar
        gen <- (.&. 0xffffffff) <$> addCounter (mNext m) 1
        ep <- myEpfd m
        r <- modifyStrict ref $ \tbl ->
            case IM.lookup key tbl of
                Nothing ->
                    let e = addW (Entry gen PReg 1 [] [] Nothing ep ready gone)
                     in (IM.insert key e tbl, Created e)
                Just e -> case ePhase e of
                    POpen ->
                        let e' = addW e{eRefs = eRefs e + 1}
                         in (IM.insert key e' tbl, Joined e')
                    PClosing -> (tbl, EnterClosed)
                    PReg -> (tbl, WaitFor (eReady e))
                    _ -> (tbl, WaitFor (eGone e))
        case r of
            EnterClosed -> throwIO (badFd name)
            WaitFor v -> restore (readMVar v) >> loop
            Created e -> do
                rc <- c_epoll_ctl (eEp e) opAdd (fromIntegral key) (cookieOf e fd) (dirBit dir)
                bump m sAdds
                if rc < 0
                    then do
                        -- 登録中は誰も参加できないので、そのまま外せる。
                        modifyStrict ref $ \tbl -> (IM.delete key tbl, ())
                        void (tryPutMVar (eReady e) ())
                        void (tryPutMVar (eGone e) ())
                        bump m sCtlErr
                        trace m ("add-failed fd=" ++ show fd ++ " errno=" ++ show (negate rc))
                        throwIO (errnoErr name rc)
                    else do
                        modifyStrict ref $ \tbl -> (IM.adjust (\x -> x{ePhase = POpen}) key tbl, ())
                        void (tryPutMVar (eReady e) ())
            Joined e -> do
                -- level の再評価。両方の向きで登録し直す(参加者どうしの MOD の順序に依存しないように)。
                rc <- c_epoll_ctl (eEp e) opMod (fromIntegral key) (cookieOf e fd) 3
                bump m sMods
                rc' <-
                    if rc == negate eNOENT
                        then do
                            -- 素の close で登録が消えている。同じエントリのまま登録し直す。
                            bump m sReAdd
                            trace m ("re-add fd=" ++ show fd)
                            r2 <- c_epoll_ctl (eEp e) opAdd (fromIntegral key) (cookieOf e fd) 3
                            return (if r2 == negate eEXIST then 0 else r2)
                        else return rc
                when (rc' < 0) $ do
                    bump m sCtlErr
                    trace m ("mod-failed fd=" ++ show fd ++ " errno=" ++ show (negate rc'))
                    leave m fd False w
                    throwIO (errnoErr name rc')

data Leave = LStay | LRetire Entry

-- | 待ちを列から外して、保持を手放す。最後の保持なら撤去する。
-- STM の待ちでは、2 回目以降の呼び出しは何もしない。
leave :: Mgr -> Fd -> Bool -> Waiter -> IO ()
leave m fd inPoller w = do
    first <- case wLeft w of
        Nothing -> return True
        Just r -> modifyStrict r $ \b -> (True, not b)
    when first $ do
        l <- modifyStrict ref $ \tbl ->
            case IM.lookup key tbl of
                Nothing -> (tbl, LStay) -- 保持している間は消えないので、来ない
                Just e ->
                    let refs = eRefs e - 1
                        ph
                            | refs > 0 = ePhase e
                            | ePhase e == POpen = PRetire
                            | ePhase e == PClosing = PFinal
                            | otherwise = ePhase e
                        e' =
                            e
                                { eRefs = refs
                                , ePhase = ph
                                , eRd = filter ((/= wKey w) . wKey) (eRd e)
                                , eWr = filter ((/= wKey w) . wKey) (eWr e)
                                }
                     in (IM.insert key e' tbl, if ph /= ePhase e then LRetire e' else LStay)
        case l of
            LStay -> return ()
            LRetire e
                -- 利用者の close アクションを poller の中で走らせない。
                | inPoller, Just _ <- eClose e -> void (forkIO (retire e))
                | otherwise -> retire e
  where
    ref = stripe m fd
    key = fdKey fd
    retire e = do
        rc <- c_epoll_ctl (eEp e) opDel (fromIntegral key) 0 0
        bump m sDels
        -- 素の close で登録が消えていれば ENOENT / EBADF になる。無害。
        when (rc < 0) $ bump m sCtlErr
        forM_ (eClose e) $ \cr -> do
            r <- try (crAction cr)
            void (tryPutMVar (crDone cr) r)
        modifyStrict ref $ \tbl -> (IM.delete key tbl, ())
        void (tryPutMVar (eGone e) ())

threadWait :: String -> Dir -> Fd -> IO ()
threadWait name dir fd = mask $ \restore -> do
    let m = theMgr
    var <- newEmptyMVar
    w <- newWaiter m (void . tryPutMVar var) False
    register m name dir fd w restore
    bump m sWaits
    trace m ("wait fd=" ++ show fd ++ " dir=" ++ show dir ++ " thread=" ++ show (wThread w))
    ok <- restore (takeMVar var) `onException` leave m fd False w
    leave m fd False w
    unless ok $ throwIO (badFd name)

-- | 'GHC.Conc.threadWaitRead' の置き換え。
threadWaitRead :: Fd -> IO ()
threadWaitRead = threadWait "threadWaitRead" DRead

-- | 'GHC.Conc.threadWaitWrite' の置き換え。
threadWaitWrite :: Fd -> IO ()
threadWaitWrite = threadWait "threadWaitWrite" DWrite

threadWaitSTM :: String -> Dir -> Fd -> IO (STM (), IO ())
threadWaitSTM name dir fd = mask $ \restore -> do
    let m = theMgr
    tv <- newTVarIO Nothing
    w <- newWaiter m (atomically . writeTVar tv . Just) True
    register m name dir fd w restore
    bump m sStmWaits
    trace m ("wait-stm fd=" ++ show fd ++ " dir=" ++ show dir ++ " thread=" ++ show (wThread w))
    let waitAction = do
            r <- readTVar tv
            case r of
                Nothing -> retry
                Just True -> return ()
                Just False -> throwSTM (badFd name)
    return (waitAction, mask_ (leave m fd False w))

-- | 'GHC.Conc.threadWaitReadSTM' の置き換え。
threadWaitReadSTM :: Fd -> IO (STM (), IO ())
threadWaitReadSTM = threadWaitSTM "threadWaitReadSTM" DRead

-- | 'GHC.Conc.threadWaitWriteSTM' の置き換え。
threadWaitWriteSTM :: Fd -> IO (STM (), IO ())
threadWaitWriteSTM = threadWaitSTM "threadWaitWriteSTM" DWrite

------------------------------------------------------------------------
-- close

data CloseStep
    = Tomb Entry
    | Wake [Waiter]
    | CWaitFor (MVar ())

-- | 'GHC.Conc.closeFdWith' の置き換え。
--
-- 待っているスレッドは EBADF で起こされる。close アクションは、待ちがすべて抜けて、
-- epoll の登録を消した後に、ちょうど 1 回実行される(実行するのは、最後に抜けたスレッド。
-- 待ちが無ければ、このスレッド)。このスレッドは完了を待つ。待つ間に非同期例外を
-- 受けても、close アクションは実行される。
closeFdWith :: (Fd -> IO ()) -> Fd -> IO ()
closeFdWith close fd = mask $ \restore -> do
    let m = theMgr
        ref = stripe m fd
        key = fdKey fd
        loop = do
            done <- newEmptyMVar
            ready <- newEmptyMVar
            gone <- newEmptyMVar
            gen <- (.&. 0xffffffff) <$> addCounter (mNext m) 1
            r <- modifyStrict ref $ \tbl ->
                case IM.lookup key tbl of
                    Nothing ->
                        let e = Entry gen PFinal 0 [] [] Nothing 0 ready gone
                         in (IM.insert key e tbl, Tomb e)
                    Just e -> case ePhase e of
                        POpen ->
                            let e' =
                                    e
                                        { ePhase = PClosing
                                        , eRd = []
                                        , eWr = []
                                        , eClose = Just (CloseReq (close fd) done)
                                        }
                             in (IM.insert key e' tbl, Wake (eRd e ++ eWr e))
                        PReg -> (tbl, CWaitFor (eReady e))
                        _ -> (tbl, CWaitFor (eGone e))
            case r of
                CWaitFor v -> restore (readMVar v) >> loop
                Tomb e -> do
                    bump m sCloseIdle
                    res <- try (close fd)
                    modifyStrict ref $ \tbl -> (IM.delete key tbl, ())
                    void (tryPutMVar (eGone e) ())
                    either (throwIO :: SomeException -> IO ()) return res
                Wake ws -> do
                    bump m sCloseWait
                    trace m ("close fd=" ++ show fd ++ " waiters=" ++ show (map wThread ws))
                    -- 先に IO の待ちを起こす。STM の待ちの保持は、このスレッドが手放す。
                    let (stm, io) = partition (maybe False (const True) . wLeft) ws
                    wakeAll m fd False False io
                    wakeAll m fd False False stm
                    res <- restore (readMVar done)
                    either throwIO return res
    loop

------------------------------------------------------------------------
-- 状態の取得

data CompatWait = CompatWait
    { cwFd :: !Fd
    , cwRead :: !Bool
    , cwThread :: !ThreadId
    , cwNanos :: !Word64
    , cwSTM :: !Bool
    }
    deriving (Show)

data CompatStats = CompatStats
    { csEntries :: !Int
    , csWaits :: !Word64
    , csStmWaits :: !Word64
    , csAdds :: !Word64
    , csMods :: !Word64
    , csDels :: !Word64
    , csPolls :: !Word64
    -- ^ epoll_wait から、通知を持って(またはエラーで)戻った回数
    , csBlockingPolls :: !Word64
    -- ^ そのうち、ブロックする呼び出しに入った回数
    , csEvents :: !Word64
    , csStaleDrops :: !Word64
    , csCtlErrors :: !Word64
    , csReAdds :: !Word64
    , csClosesWithWaiters :: !Word64
    , csClosesIdle :: !Word64
    }
    deriving (Show)

-- | いま待っているスレッドの一覧。
compatWaits :: IO [CompatWait]
compatWaits = do
    let m = theMgr
    now <- getMonotonicTimeNSec
    tbls <- mapM readIORef (elems (mStripes m))
    return
        [ CompatWait (Fd (fromIntegral k)) rd (wThread w) (now - min now (wSince w)) (maybe False (const True) (wLeft w))
        | tbl <- tbls
        , (k, e) <- IM.toList tbl
        , (rd, ws) <- [(True, eRd e), (False, eWr e)]
        , w <- ws
        ]

-- | テーブルの全エントリ(fd、状態、保持の数、待ちの数)。調査用。
compatDump :: IO [String]
compatDump = do
    tbls <- mapM readIORef (elems (mStripes theMgr))
    return
        [ "fd=" ++ show k ++ " gen=" ++ show (eGen e) ++ " " ++ show (ePhase e) ++ " refs=" ++ show (eRefs e)
            ++ " rd=" ++ show (length (eRd e)) ++ " wr=" ++ show (length (eWr e))
            ++ " close=" ++ show (maybe False (const True) (eClose e))
        | tbl <- tbls
        , (k, e) <- IM.toList tbl
        ]

compatStats :: IO CompatStats
compatStats = do
    let m = theMgr
        g i = readCounter (mStats m ! i)
    n <- sum . map IM.size <$> mapM readIORef (elems (mStripes m))
    CompatStats n
        <$> g sWaits
        <*> g sStmWaits
        <*> g sAdds
        <*> g sMods
        <*> g sDels
        <*> g sPolls
        <*> g sBlocks
        <*> g sEvents
        <*> g sStale
        <*> g sCtlErr
        <*> g sReAdd
        <*> g sCloseWait
        <*> g sCloseIdle

-- | 環境変数 GUARDED_IO_STATS にファイル名があれば、1 秒ごとに統計と待ちの一覧を書く。
statsLoop :: FilePath -> IO ()
statsLoop path = forever $ do
    threadDelay 1000000
    r <- try $ do
        st <- compatStats
        ws <- compatWaits
        writeFile path (unlines (show st : map show ws))
    case r of
        Left e -> hPutStrLn stderr ("guarded-compat-stats: " ++ show (e :: SomeException))
        Right () -> return ()
