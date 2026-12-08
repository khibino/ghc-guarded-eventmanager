# guarded-io(試作)

fd をガードオブジェクトで包む I/O 待ちの、ライブラリレベルの試作です。
設計は `../DESIGN-guarded-eventmanager.md`、状態管理のモデル検査は `../model/` にあります。

- 対象: Linux(epoll)、GHC 9.6.7、threaded RTS
- 依存: base、containers、bytestring。`GHC.Event` は使いません
- 範囲: 明示的なガードだけ。epoll 1 つ + poller スレッド 1 本

## 使い方

```haskell
import System.IO.Guarded

main :: IO ()
main = do
    (a, b) <- socketPair          -- ノンブロッキングの fd
    ga <- newGuard a              -- epoll への登録は、ここで 1 回だけ
    gb <- newGuard b
    guardSendAll ga "hello"
    bs <- guardRecv gb 4096       -- 読めなければ待つ。待ちに epoll_ctl は伴わない
    print bs
    closeGuard ga                 -- 待ちを起こし、保持が 0 になってから close(2)
    closeGuard gb
```

自前の操作は、`Nothing` を「EAGAIN だった」として返す関数で書きます。

```haskell
withReadReady  :: Guard -> (Fd -> IO (Maybe a)) -> IO a
withWriteReady :: Guard -> (Fd -> IO (Maybe a)) -> IO a
```

## ビルドとテスト

```
cabal build
cabal run guarded-test
```

eventlog を取る場合:

```
GUARDED_IO_TRACE=1 $(cabal list-bin guarded-test) +RTS -N4 -lu -olguarded.eventlog -RTS
```

## 構成

- `src/System/IO/Guarded/Core.hs`: Manager、ガード、待ち、close、状態の取得
- `src/System/IO/Guarded/Posix.hs`: read / write / accept / connect と、テスト用の fd の用意
- `cbits/guarded.c`: epoll とシステムコールの包み。失敗は「負の errno」を戻り値で返す
- `test/Main.hs`: テスト

## 設計との対応

- **登録は 2 回**(設計書 4.2): `newGuardWith` が ADD、`finalize` が DEL。待ちの経路に `epoll_ctl` は無い。
- **待ちの手順**(4.3、4.8): `withReady`。操作を試し、`Nothing` なら「Closing なら抜ける / 通知の番号が変わっていればやり直す / 同じなら ready を下ろして列に入る」を 1 回の `atomicModifyIORef'` で行う。
- **先頭だけ起こす + バトン渡し**(4.8): `notify`、`passBaton`、`cancelWait`。
- **保持と close**(4.5): 参照カウントと状態を同じ `IORef` に置く。`closeGuard` は Closing にして全員を起こす。
- **`mask` の規則**(4.6): `mask` の区間にあるのは `atomicModifyIORef'`、`tryPutMVar`、unsafe な FFI だけ。割り込み可能なのは、利用者の操作と `takeMVar` の待ちだけ。`uninterruptibleMask` は使っていない。
- **世代番号**(4.4): epoll の `data.u64` に cookie を入れ、表に無い cookie の通知は捨てる。
- **宣言した制約の検査**(4.7): `newGuardWith mgr Single Shared fd`。違反は `GuardBusy`。
- **状態の取得**(6 節): `guardInfo`、`managerGuards`、`lookupFd`、`managerStats`。
- **eventlog**(6 節): `Debug.Trace.traceEventIO` で `guarded: ...` を出す。種類は new / wait / ready / cancel / busy / close-begin / closed / stale-drop / register-failed / del-error / poll-error。

close(2) を実行するのは、保持を 0 にしたスレッド(保持が無ければ closer)です。
closer が待ちの最中に非同期例外を受けても、close が必ず完了するようにするためです。
モデル 1(`../model/guard_model.py`)は、この形で検査しています。

## テストで確かめたこと

- 読み待ちを 5000 回くり返すセッションが動く
- ADD の時点ですでに読める場合に、通知が出る(設計書 8 節の未確認事項の 1 つ)
- close が待ちを起こし、待っていたスレッドは `GuardClosed` を受け取る
- 閉じた後の利用は、fd 番号が再利用されても、古いガードでは `GuardClosed` になる
- close(2) は、保持しているスレッドが抜けるまで実行されない
- `timeout` で待ちを抜けられ、その後もガードを使える
- `Single` の違反が `GuardBusy` になる
- 待っているスレッドと fd を、外から取得できる
- 書き側の待ち(8 MiB の送信)
- 1 つの listen ソケットを 4〜8 スレッドで accept し、途中で 5 本を kill しても、500 接続すべてが accept される
- 待ちと close を競わせて番号を再利用し続けても(4000 回)、`epoll_ctl` の失敗が 0 で、表に何も残らない
- エコー 200 本を無作為な時点で close しても、全スレッドが終わる

`-N1`、`-N2`、`-N4`、`-N8`、`-N16` で各 40 回(計 200 回)実行し、失敗は 0 回でした(2026-12-03)。

## 互換層(`System.IO.Guarded.Compat`)

`GHC.Conc` の `threadWaitRead` / `threadWaitWrite` / `threadWaitReadSTM` / `threadWaitWriteSTM` / `closeFdWith` と同じ型の置き換えです。network パッケージの import を差し替えて使います(`../bowline-try/`)。

- 待ちの間だけ epoll に登録する(最初の待ちが ADD、参加が MOD、最後の待ちが DEL)。
- 状態の取得: `compatWaits`(待っているスレッドの一覧)、`compatStats`、`compatDump`。
- 環境変数 `GUARDED_IO_STATS=ファイル` で、1 秒ごとに統計と待ちの一覧を書き出す。
- 環境変数 `GUARDED_IO_TRACE=1` で、待ちと close を eventlog に出す。
- テストは `cabal run compat-test`。

## 性能の比較

`bench/run.sh` が、同じエコー処理を MIO、互換層、明示的なガードの 3 通りで動かして、毎秒の往復数を出します。結果は `bench/result-*.txt`(1 が最初の試作、4 が改善後)、考察は設計書の 12 節にあります。

- poller は capability ごとに 1 本。まずブロックしない poll を試し、空の時だけブロックする。
- 共有の状態の更新は `System.IO.Guarded.Atomic`(先に評価してから CAS、原子的な加算)で行う。`atomicModifyIORef'` は、複数の capability で競合すると極端に遅くなる。
- eventlog への出力は、環境変数 `GUARDED_IO_TRACE` がある時だけ行う。
- `bench duplex MODE PAIRS MESSAGES` は、1 つのソケットを読むスレッドと書くスレッドが同時に使う場合を測る。
- 明示的なガードは、待ちに入るスレッドの capability の epoll に登録先を移す。`GUARDED_IO_MIGRATE=0` で止められる(比較用)。
- `GUARDED_IO_TRACE=stderr` で、経過を標準エラーに出す。`GUARDED_IO_STATS=ファイル` で、1 秒ごとに統計を書き出す。
- `modifyStrict` は `NOINLINE` でなければならない(設計書 14.3 節)。

## まだ無いもの

- 互換層と明示的なガードの統合(いまは別の epoll を持つ)
- 直列化(`withReadExclusive` / `withWriteExclusive`)
- STM での待ち(give-up 条件との合成)
- Manager の終了処理
- ガードが close されずに捨てられた時の処理(ファイナライザ)
- UDP(`recvfrom` / `sendto`)、network の `Socket` との接続

## 既知の注意点

- `GuardInfo` は `ThreadId` を持つので、保持している間はそのスレッドが GC されません。
- `closeGuard` は close(2) の完了まで待ちます。保持したスレッドが操作の中でブロックし続けると、終わりません。その場合は `guardInfo` の `giReadHolders` / `giWriteHolders` で、どのスレッドが保持しているかが分かります。
- fd はノンブロッキングであることが前提です。
