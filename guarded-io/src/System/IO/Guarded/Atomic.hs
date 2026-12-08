{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE UnboxedTuples #-}

-- | 競合に強い原子的な更新。
--
-- 'Data.IORef.atomicModifyIORef'' は、まず未評価の値(サンク)を書き込み、その後で評価する。
-- 複数の capability が同じ 'IORef' を更新すると、ほかのスレッドが評価している最中のサンクを
-- 踏んで、そのスレッドの完了を待つことになる(スケジューラを経由する、高くつく待ち)。
-- ここでは、新しい値を先に評価してから CAS で書き込む。
module System.IO.Guarded.Atomic
    ( modifyStrict
    , Counter
    , newCounter
    , incrCounter
    , addCounter
    , readCounter
    , maxCounter
    ) where

import Data.Word
import GHC.Exts
import GHC.IO (IO (..))
import GHC.IORef (IORef (..))
import GHC.STRef (STRef (..))

-- | 新しい値と結果を WHNF まで評価してから、CAS で書き込む。失敗したらやり直す。
-- 関数は複数回呼ばれうる。副作用の無い、短い関数だけを渡すこと。
--
-- NOINLINE は必須。CAS はポインタの比較で、比較対象は「読み出したポインタそのもの」で
-- なければならない。インライン展開されると、渡した関数の中の @case old of@ と合わさって、
-- 最適化器が @old@ を「評価済みの(タグつきの)ポインタ」に置き換えることがある。
-- 'IORef' の中身がタグなしのポインタやインダイレクションだと、CAS が永久に失敗する。
-- 展開しなければ、この関数の中では @old@ を調べないので、読み出したポインタがそのまま渡る。
modifyStrict :: IORef a -> (a -> (a, b)) -> IO b
modifyStrict (IORef (STRef r)) f = IO loop
  where
    loop s0 = case readMutVar# r s0 of
        (# s1, old #) -> case f old of
            (!new, !b) -> case casMutVar# r old new s1 of
                (# s2, 0#, _ #) -> (# s2, b #)
                (# s2, _, _ #) -> loop s2
{-# NOINLINE modifyStrict #-}

-- | 64 ビットの原子的なカウンタ。
data Counter = Counter (MutableByteArray# RealWorld)

newCounter :: Word64 -> IO Counter
newCounter w = IO $ \s0 -> case newByteArray# 8# s0 of
    (# s1, arr #) -> case writeIntArray# arr 0# (toI w) s1 of
        s2 -> (# s2, Counter arr #)

toI :: Word64 -> Int#
toI w = case fromIntegral w of I# i -> i

-- | 加算して、加算する前の値を返す。
addCounter :: Counter -> Word64 -> IO Word64
addCounter (Counter arr) d = IO $ \s0 ->
    case fetchAddIntArray# arr 0# (toI d) s0 of
        (# s1, old #) -> (# s1, fromIntegral (I# old) #)

incrCounter :: Counter -> IO ()
incrCounter c = () <$ addCounter c 1

readCounter :: Counter -> IO Word64
readCounter (Counter arr) = IO $ \s0 -> case atomicReadIntArray# arr 0# s0 of
    (# s1, v #) -> (# s1, fromIntegral (I# v) #)

-- | 最大値を記録する(競合時は、わずかに古い値が残ることがある。統計用)。
maxCounter :: Counter -> Word64 -> IO ()
maxCounter c@(Counter arr) v = do
    cur <- readCounter c
    if v <= cur
        then return ()
        else IO $ \s0 -> case atomicWriteIntArray# arr 0# (toI v) s0 of
            s1 -> (# s1, () #)
