"""モデル 5: ONESHOT を使うガード(REPORT-udp-notify.md の 4 節、14 節)。

モデル 1(guard_model.py)に、次のものを足した。
  - 読みと書きの 2 つの向き。待ち枠(ready、tick、列)は向きごと
  - カーネルの登録の状態: 有効な向き(arm)と、epoll の ready list に載っているか(rdl)
  - EPOLLONESHOT: 通知を 1 回渡すと、両方の向きが無効になる
  - 登録を戻す操作(rearm): gLock を取る → 読みの列を見る → 書きの列を見る → MOD → gLock を放す
    待ちの列に入ったスレッドと、通知を配った後の poller が実行する
  - 登録先の移動(migrate): gLock を試す → DEL → 自分の capability の epoll に ADD
  - capability ごとの poller。通知を受け取る、向きごとに配る、登録を戻す、は別々の手順
  - 後始末(finalize)は、gLock の下で DEL して「登録なし」の印を付ける。rearm は印を見たら何もしない

カーネルについての前提(Linux の epoll):
  - 到着(読めるデータ、書ける空き)は、その向きが有効な時だけ、登録を ready list に載せる
  - epoll_wait は、ready list から取り出した時点で「今 ready で、かつ有効な向き」を計算する。
    1 つも無ければ捨てる。あれば渡して、両方の向きを無効にする(ONESHOT)
  - MOD は、有効な向きを置き換え、その時点で ready な向きがあれば ready list に載せる
  - ADD は、読み + 書きを有効にして登録し、その時点で ready なら ready list に載せる
  - DEL は、登録と、ready list に載っているものを消す。取り出し済みの通知は消えない

向き: 0 = 読み、1 = 書き。data[d] は、その向きで成功できる回数(届いたデータ、送信バッファの空き)。

reader / writer の位置(pc):
  A 保持を取る    R tick を読む    S システムコール    E EAGAIN の後(列に入る)
  M0 M1 M2 M3 登録先の移動         r0 r1 r2 r3 登録を戻す
  W 待ち          P バトン渡し     L 解放              F0 F1 F2 F3 後始末    D 終了
poller の位置:
  i  epoll_wait   nr 読みを配る   nw 書きを配る(どちらも、表を引くことを含む)   r0 r1 r2 r3 登録を戻す
closer の位置:
  c0 開始前   k0 k1 k2 k3 後始末   cw 合図を待つ   cD 終了

variant(わざと壊した設計、または前提を外したもの):
  no_waiter_rearm    : 待ちに入るスレッドが登録を戻さない
  no_poller_rearm    : poller が、配った後に登録を戻さない
  rearm_both         : 登録を戻す時に、待ちのいない向きも有効にする
  no_lock            : rearm が gLock を取らない
  unguarded_finalize : 後始末が gLock を取らず、印も付けない(修正前の実装)
  migrate_no_lock    : 移動が gLock を取らない
  mod_no_recheck     : (前提を外す)MOD が、その時点の ready を評価しない
"""
from collections import namedtuple
from explore import explore, report, print_trace

S = namedtuple('S', 'data budget arm rdl reg kopen home lock gone g refs slots pend sig th cl po')
# slots[d] = (ready, tick, queue)   th[i] = (pc, ops, t, baton, canc, x)   po[p] = (pc, flags, x)

TICK_MAX = 10
DN = ('読み', '書き')


def make_init(dirs, ops, arrivals, cancels, closers=0, ccancels=0, npoll=1, data0=(0, 0)):
    th = tuple(('A', ops, 0, False, cancels, 0) for _ in dirs)
    return S(data=data0, budget=arrivals, arm=3, rdl=data0 != (0, 0), reg=True, kopen=True,
             home=0, lock=False, gone=False, g='O', refs=0,
             slots=((False, 0, ()), (False, 0, ())), pend=(), sig=(False,) * len(dirs), th=th,
             cl=tuple(('c0', ccancels) for _ in range(closers)),
             po=tuple(('i', 0, 0) for _ in range(npoll)))


def set_th(s, i, **kw):
    d = dict(zip(('pc', 'ops', 't', 'baton', 'canc', 'x'), s.th[i]))
    d.update(kw)
    new = (d['pc'], d['ops'], d['t'], d['baton'], d['canc'], d['x'])
    return s._replace(th=s.th[:i] + (new,) + s.th[i + 1:])


def set_po(s, p, pc, flags=0, x=0):
    return s._replace(po=s.po[:p] + ((pc, flags, x),) + s.po[p + 1:])


def set_cl(s, k, pc, canc=None):
    new = (pc, s.cl[k][1] if canc is None else canc)
    return s._replace(cl=s.cl[:k] + (new,) + s.cl[k + 1:])


def set_sig(s, i, v):
    return s._replace(sig=s.sig[:i] + (v,) + s.sig[i + 1:])


def set_slot(s, d, **kw):
    v = dict(zip(('ready', 'tick', 'queue'), s.slots[d]))
    v.update(kw)
    new = (v['ready'], v['tick'], v['queue'])
    return s._replace(slots=s.slots[:d] + (new,) + s.slots[d + 1:])


def readynow(s):
    return (1 if s.data[0] > 0 else 0) | (2 if s.data[1] > 0 else 0)


def make_step(dirs, variant=None, strong_edge=False, migrate=False):
    npoll_of = lambda s: len(s.po)

    # --- カーネル ---
    def k_mod(s, mask):
        if not s.kopen:
            return '閉じた後の利用'
        if not s.reg:
            return 'MOD が ENOENT'
        rdl = s.rdl or (variant != 'mod_no_recheck' and bool(readynow(s) & mask))
        return s._replace(arm=mask, rdl=rdl)

    def k_add(s, home):
        if not s.kopen:
            return '閉じた後の利用'
        if s.reg:
            return 'ADD が EEXIST'
        return s._replace(reg=True, home=home, arm=3, rdl=bool(readynow(s)))

    def k_del(s):
        if not s.kopen:
            return '閉じた後の利用'
        if not s.reg:
            return 'DEL が ENOENT'
        return s._replace(reg=False, arm=0, rdl=False)

    # --- 起こす ---
    def wake(s, ids):
        return s._replace(pend=tuple(sorted(set(s.pend) | set(ids))))

    def wake_head(s, d):
        q = s.slots[d][2]
        if not q:
            return s
        return wake(set_slot(s, d, queue=q[1:]), (q[0],))

    def notify(s, d):
        tick = s.slots[d][1] + 1
        if tick > TICK_MAX:
            return '通知が出続ける'
        ns = set_slot(s, d, ready=True, tick=tick)
        return wake_head(ns, d) if ns.g == 'O' else ns

    # --- 登録を戻す。(ラベル, 次の状態 or 違反, 次の位置, 次の x) のリスト。位置 None は終わり ---
    def rearm(s, pc, x):
        if pc == 'r0':
            if variant == 'no_lock':
                return [("rearm: (ロックなし)", s, 'r1', 0)]
            if s.lock:
                return []
            if s.gone and variant != 'unguarded_finalize':
                return [("rearm: 登録なしの印を見て、何もしない", s, None, 0)]
            return [("rearm: gLock を取る", s._replace(lock=True), 'r1', 0)]
        if pc == 'r1':
            return [("rearm: 読みの列を見る", s, 'r2', 1 if s.slots[0][2] else 0)]
        if pc == 'r2':
            return [("rearm: 書きの列を見る", s, 'r3', x | (2 if s.slots[1][2] else 0))]
        ns = s
        lab = "rearm: 待ちがいないので MOD しない"
        if x:
            mask = 3 if variant == 'rearm_both' else x
            ns = k_mod(s, mask)
            lab = f"rearm: MOD(向き={mask})"
        if not isinstance(ns, str) and variant != 'no_lock':
            ns = ns._replace(lock=False)
        return [(lab + "、gLock を放す", ns, None, 0)]

    # --- 後始末の 1 手。(ラベル, 次の状態 or 違反) か None(進めない) ---
    def fin_step(s, stage):
        guarded = variant != 'unguarded_finalize'
        if stage == 0:
            if not guarded:
                return "(ロックなし)", s
            if s.lock:
                return None
            return "gLock を取る", s._replace(lock=True)
        if stage == 1:
            ns = k_del(s)
            if not isinstance(ns, str) and guarded:
                ns = ns._replace(gone=True, lock=False)
            return "DEL" + ("、印を付けて gLock を放す" if guarded else ""), ns
        if stage == 2:
            if not s.kopen:
                return "close(2)", '二重の close(2)'
            return "close(2)", s._replace(kopen=False)
        return "Closed にして合図(表から消す)", s._replace(g='X')

    def step(s):
        trs = []

        # --- 環境: 到着 ---
        for d in (0, 1):
            if s.budget[d] > 0 and s.kopen:
                data = tuple(v + 1 if e == d else v for e, v in enumerate(s.data))
                budget = tuple(v - 1 if e == d else v for e, v in enumerate(s.budget))
                edge = strong_edge or s.data[d] == 0
                rdl = s.rdl or (s.reg and bool(s.arm & (1 << d)) and edge)
                trs.append((f"到着({DN[d]})", 'env', s._replace(data=data, budget=budget, rdl=rdl)))

        # --- poller ---
        for p, (pc, flags, x) in enumerate(s.po):
            n = f"P{p}"
            if pc == 'i':
                if s.rdl and s.reg and s.home == p:
                    rev = readynow(s) & s.arm
                    if rev:
                        trs.append((f"{n}: 通知を受け取る(向き={rev})。登録は無効になる", 'sys',
                                    set_po(s._replace(rdl=False, arm=0), p, 'nr' if rev & 1 else 'nw', rev)))
                    else:
                        trs.append((f"{n}: ready list から取り出すが、渡すものが無い", 'sys',
                                    s._replace(rdl=False)))
            elif pc in ('nr', 'nw'):
                d = 0 if pc == 'nr' else 1
                ns = notify(s, d)
                if s.g == 'X':
                    trs.append((f"{n}: 表に無いので捨てる", 'sys', set_po(s, p, 'i')))
                elif isinstance(ns, str):
                    trs.append((f"{n}: {DN[d]}を配る", 'sys', ns))
                else:
                    if pc == 'nr' and flags & 2:
                        to = 'nw'
                    else:
                        to = 'i' if variant == 'no_poller_rearm' else 'r0'
                    trs.append((f"{n}: {DN[d]}を配る(ready を立て、先頭を列から外す)", 'sys',
                                set_po(ns, p, to, flags)))
            else:
                for lab, ns, to, nx in rearm(s, pc, x):
                    if isinstance(ns, str):
                        trs.append((f"{n}: {lab}", 'sys', ns))
                    else:
                        trs.append((f"{n}: {lab}", 'sys', set_po(ns, p, to or 'i', 0, nx)))

        # --- 合図の配送 ---
        for i in s.pend:
            ns = set_sig(s._replace(pend=tuple(v for v in s.pend if v != i)), i, True)
            trs.append((f"T{i} に合図が届く", 'sys', ns))

        # --- closer ---
        for k, (pc, canc) in enumerate(s.cl):
            n = f"C{k}"
            if pc == 'c0':
                if s.g == 'O':
                    fin = s.refs == 0
                    ids = s.slots[0][2] + s.slots[1][2]
                    ns = set_slot(set_slot(s, 0, queue=()), 1, queue=())
                    ns = wake(ns._replace(g='F' if fin else 'C'), ids)
                    lab = "Finalizing" if fin else "Closing"
                    trs.append((f"{n}: {lab} にして全員を列から外す", 'env',
                                set_cl(ns, k, 'k0' if fin else 'cw')))
                else:
                    trs.append((f"{n}: close(すでに始まっている)", 'env', set_cl(s, k, 'cw')))
            elif pc in ('k0', 'k1', 'k2', 'k3'):
                st = int(pc[1])
                r = fin_step(s, st)
                if r is not None:
                    lab, ns = r
                    if isinstance(ns, str):
                        trs.append((f"{n}: {lab}", 'sys', ns))
                    else:
                        trs.append((f"{n}: {lab}", 'sys', set_cl(ns, k, 'cw' if st == 3 else f"k{st + 1}")))
            elif pc == 'cw':
                if s.g == 'X':
                    trs.append((f"{n}: Closed の合図を受けて戻る", 'sys', set_cl(s, k, 'cD')))
                elif canc > 0:
                    trs.append((f"{n}: 合図を待つ最中に非同期例外", 'env', set_cl(s, k, 'cD', canc - 1)))

        # --- reader / writer ---
        for i, (pc, ops, t, baton, canc, x) in enumerate(s.th):
            d = dirs[i]
            ready, tick, queue = s.slots[d]
            cap = i % npoll_of(s)
            n = f"T{i}({DN[d]})"

            # 非同期例外。移動と rearm は mask の中なので、そこでは受けない
            if canc > 0 and pc in ('R', 'S', 'W'):
                ns = s
                if i in queue:
                    ns = set_slot(ns, d, queue=tuple(v for v in queue if v != i))
                    held = False
                else:
                    held = baton or pc == 'W'
                    ns = ns._replace(pend=tuple(v for v in ns.pend if v != i))
                if held and ns.g == 'O' and ns.slots[d][0]:
                    ns = wake_head(ns, d)
                trs.append((f"{n}: 非同期例外で抜ける", 'env',
                            set_th(ns, i, pc='L', ops=0, baton=False, canc=canc - 1)))

            if pc == 'A':
                if s.g == 'O':
                    trs.append((f"{n}: 保持を取る", 'sys', set_th(s._replace(refs=s.refs + 1), i, pc='R')))
                else:
                    trs.append((f"{n}: 保持に失敗(閉じている)", 'sys', set_th(s, i, pc='D')))

            elif pc == 'R':
                trs.append((f"{n}: tick を読む", 'sys', set_th(s, i, pc='S', t=tick)))

            elif pc == 'S':
                if not s.kopen:
                    trs.append((f"{n}: 閉じた fd にシステムコール", 'sys', '閉じた後の利用'))
                elif s.data[d] > 0:
                    data = tuple(v - 1 if e == d else v for e, v in enumerate(s.data))
                    trs.append((f"{n}: システムコール成功", 'sys', set_th(s._replace(data=data), i, pc='P')))
                else:
                    trs.append((f"{n}: システムコール EAGAIN", 'sys', set_th(s, i, pc='E')))

            elif pc == 'E':
                if s.g != 'O':
                    trs.append((f"{n}: Closing を見て抜ける", 'sys', set_th(s, i, pc='L', ops=0)))
                elif tick != t:
                    trs.append((f"{n}: 新しい通知があったので、やり直す", 'sys', set_th(s, i, pc='R')))
                else:
                    q = (i,) + queue if baton else queue + (i,)
                    ns = set_sig(set_slot(s, d, ready=False, queue=q), i, False)
                    to = 'M0' if migrate else ('W' if variant == 'no_waiter_rearm' else 'r0')
                    trs.append((f"{n}: ready を下ろして列に入る", 'sys', set_th(ns, i, pc=to, baton=False)))

            elif pc in ('M0', 'M1', 'M2', 'M3'):
                after = 'W' if variant == 'no_waiter_rearm' else 'r0'
                nolock = variant == 'migrate_no_lock'
                if pc == 'M0':
                    same = s.home == cap
                    trs.append((f"{n}: 登録先を見る({'同じ' if same else '違う'})", 'sys',
                                set_th(s, i, pc=after if same else 'M1')))
                elif pc == 'M1':
                    if s.lock and not nolock:
                        trs.append((f"{n}: gLock が取れないので、移さない", 'sys', set_th(s, i, pc=after)))
                    elif s.home == cap:
                        trs.append((f"{n}: すでに移っている", 'sys', set_th(s, i, pc=after)))
                    else:
                        ns = s if nolock else s._replace(lock=True)
                        trs.append((f"{n}: 移動: gLock を取る", 'sys', set_th(ns, i, pc='M2')))
                elif pc == 'M2':
                    ns = k_del(s)
                    trs.append((f"{n}: 移動: DEL", 'sys', ns if isinstance(ns, str) else set_th(ns, i, pc='M3')))
                else:
                    ns = k_add(s, cap)
                    if not isinstance(ns, str):
                        ns = set_th(ns if nolock else ns._replace(lock=False), i, pc=after)
                    trs.append((f"{n}: 移動: ADD(epoll {cap})、gLock を放す", 'sys', ns))

            elif pc in ('r0', 'r1', 'r2', 'r3'):
                for lab, ns, to, nx in rearm(s, pc, x):
                    if isinstance(ns, str):
                        trs.append((f"{n}: {lab}", 'sys', ns))
                    else:
                        trs.append((f"{n}: {lab}", 'sys', set_th(ns, i, pc=to or 'W', x=nx)))

            elif pc == 'W':
                if s.sig[i]:
                    if s.g != 'O':
                        trs.append((f"{n}: 起きて Closing を見る", 'sys', set_th(s, i, pc='L', ops=0)))
                    else:
                        trs.append((f"{n}: 起きる", 'sys', set_th(s, i, pc='R', baton=True)))

            elif pc == 'P':
                ns = wake_head(s, d) if s.g == 'O' and ready else s
                trs.append((f"{n}: バトンを渡す", 'sys', set_th(ns, i, pc='L', ops=ops - 1, baton=False)))

            elif pc == 'L':
                refs = s.refs - 1
                fin = s.g == 'C' and refs == 0
                ns = s._replace(refs=refs, g='F' if fin else s.g)
                if fin:
                    trs.append((f"{n}: 解放(最後の保持。Finalizing にする)", 'sys', set_th(ns, i, pc='F0')))
                else:
                    trs.append((f"{n}: 解放", 'sys', set_th(ns, i, pc='A' if ops > 0 else 'D')))

            elif pc in ('F0', 'F1', 'F2', 'F3'):
                st = int(pc[1])
                r = fin_step(s, st)
                if r is not None:
                    lab, ns = r
                    if isinstance(ns, str):
                        trs.append((f"{n}: {lab}", 'sys', ns))
                    else:
                        to = ('A' if ops > 0 else 'D') if st == 3 else f"F{st + 1}"
                        trs.append((f"{n}: {lab}", 'sys', set_th(ns, i, pc=to)))

        return trs
    return step


def make_quiescent(dirs):
    def quiescent(s):
        v = []
        for i, th in enumerate(s.th):
            if th[0] == 'W' and not s.sig[i]:
                d = dirs[i]
                if s.g != 'O':
                    v.append('close 後も待ち続ける')
                else:
                    if s.data[d] > 0:
                        v.append('起床の取りこぼし')
                    if not (s.reg and s.arm & (1 << d)):
                        v.append('待ちがいるのに登録が無効')
            elif th[0] not in ('W', 'D'):
                v.append('スレッドが止まっている')
        if any(p[0] != 'i' for p in s.po):
            v.append('poller が止まっている')
        if s.g in ('C', 'F'):
            v.append('close が終わらない')
        if s.lock:
            v.append('gLock が残る')
        return v
    return quiescent


def terminal(s):
    v = []
    if all(th[0] == 'D' for th in s.th) and s.refs != 0:
        v.append('参照カウントの不整合')
    if s.refs < 0:
        v.append('参照カウントの不整合')
    if s.g == 'X' and (s.kopen or s.reg):
        v.append('Closed なのに fd か登録が残る')
    return v


def show(s):
    ths = " ".join(f"T{i}:{th[0]}{'*' if s.sig[i] else ''}" for i, th in enumerate(s.th))
    cls = " ".join(f"C{k}:{c[0]}" for k, c in enumerate(s.cl))
    pos = " ".join(f"P{p}:{c[0]}" for p, c in enumerate(s.po))
    sl = " ".join(f"{DN[d]}(ready={int(r)} tick={t} 列={list(q)})" for d, (r, t, q) in enumerate(s.slots))
    return (f"data={s.data} arm={s.arm} rdl={int(s.rdl)} reg={int(s.reg)} home={s.home} lock={int(s.lock)} "
            f"g={s.g} refs={s.refs} {sl} pend={list(s.pend)} {ths} {pos} {cls}")


def run(job):
    """1 つの設定を検査する。(想定どおりか, 出力) を返す。別のプロセスで実行する。"""
    import io, contextlib
    name, expect_ok, dirs, variant, strong_edge, migrate, cfg = job
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        try:
            r = explore(make_init(dirs, **cfg), make_step(dirs, variant, strong_edge, migrate),
                        make_quiescent(dirs), terminal, max_states=6_000_000)
        except RuntimeError as e:
            print(f"[想定外] {name}: {e}")
            return False, buf.getvalue()
        good = report(name, r, expect_ok)
        if r.viol:
            print_trace(r, min(r.viol, key=lambda k: len(r.trace(k)[0])), show)
    return good, buf.getvalue()


def cfg_name(dirs, migrate, cfg):
    who = "".join("RW"[d] for d in dirs)
    rest = " ".join(f"{k}={v}" for k, v in cfg.items())
    return f"スレッド={who} {rest}" + (" 移動あり" if migrate else "")


def main():
    from multiprocessing import Pool
    R, W = 0, 1
    cfgs = [
        # 読みだけ。書きは常に ready(待つスレッドはいない)
        ((R, R), False, dict(ops=2, arrivals=(2, 0), cancels=0, data0=(0, 1))),
        ((R, R, R), False, dict(ops=1, arrivals=(1, 0), cancels=0, data0=(0, 1))),
        ((R, R), False, dict(ops=1, arrivals=(2, 0), cancels=1, data0=(0, 1))),
        # 読みと書きが 1 人ずつ。片方の通知で、もう片方の登録も止まる
        ((R, W), False, dict(ops=2, arrivals=(1, 1), cancels=0)),
        ((R, W), False, dict(ops=1, arrivals=(2, 2), cancels=0)),
        ((R, W), False, dict(ops=1, arrivals=(1, 1), cancels=1)),
        ((R, R, W), False, dict(ops=1, arrivals=(1, 1), cancels=0)),
        # close との組み合わせ
        ((R, W), False, dict(ops=1, arrivals=(1, 1), cancels=0, closers=1, ccancels=1)),
        ((R, R), False, dict(ops=1, arrivals=(1, 0), cancels=1, closers=2, ccancels=0, data0=(0, 1))),
        ((R, W), False, dict(ops=2, arrivals=(1, 1), cancels=0, closers=1, ccancels=0)),
        # 登録先の移動(poller 2 本)
        ((R, R), True, dict(ops=1, arrivals=(2, 0), cancels=0, npoll=2, data0=(0, 1))),
        ((R, W), True, dict(ops=1, arrivals=(1, 1), cancels=0, npoll=2)),
        ((R, R), True, dict(ops=1, arrivals=(1, 0), cancels=1, npoll=2)),
        ((R, W), True, dict(ops=1, arrivals=(1, 1), cancels=0, npoll=2, closers=1, ccancels=0)),
    ]
    good_jobs = []
    for dirs, migrate, cfg in cfgs:
        for strong in (False, True):
            name = cfg_name(dirs, migrate, cfg) + (" 通知=到着ごと" if strong else " 通知=空→非空のみ")
            good_jobs.append((name, True, dirs, None, strong, migrate, cfg))
    broken = [
        ('no_waiter_rearm', (R,), False, dict(ops=1, arrivals=(1, 0), cancels=0, data0=(0, 1))),
        ('no_poller_rearm', (R, W), False, dict(ops=1, arrivals=(1, 1), cancels=0)),
        ('rearm_both', (R,), False, dict(ops=1, arrivals=(1, 0), cancels=0, data0=(0, 1))),
        ('no_lock', (R, W), False, dict(ops=1, arrivals=(1, 1), cancels=0)),
        ('unguarded_finalize', (R, W), False, dict(ops=1, arrivals=(1, 1), cancels=0, closers=1)),
        ('migrate_no_lock', (R, R), True, dict(ops=1, arrivals=(1, 0), cancels=0, npoll=2)),
        ('mod_no_recheck', (R,), False, dict(ops=1, arrivals=(1, 0), cancels=0, data0=(0, 1))),
    ]
    bad_jobs = [(v + ": " + cfg_name(dirs, migrate, cfg), False, dirs, v, False, migrate, cfg)
                for v, dirs, migrate, cfg in broken]
    with Pool(min(32, len(good_jobs) + len(bad_jobs))) as pool:
        res = pool.map(run, good_jobs + bad_jobs, chunksize=1)
    print("== 設計どおり(違反なしを期待) ==")
    for _, out in res[:len(good_jobs)]:
        print(out, end="")
    print()
    print("== わざと壊した設計、前提を外したもの(違反の検出を期待) ==")
    for _, out in res[len(good_jobs):]:
        print(out, end="")
    return all(g for g, _ in res)


if __name__ == '__main__':
    import sys
    sys.exit(0 if main() else 1)
