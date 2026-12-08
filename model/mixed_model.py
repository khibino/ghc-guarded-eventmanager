"""モデル 3: 明示的なガードと一時的なガードの混在(設計書 5.2、5.3 節)。

1 つの fd 番号に対して、次のものが同時に動く。
  - 生の fd の待ち(threadWaitRead 相当。level の意味を期待する)
  - 明示的なガードの作成(newGuard)、その読み手、close

ガードの種類は 1 つで、「常設(perm)」のビットだけが違う。保持の数(refs)は、
明示的なガードの読み手と、生の fd の待ちを、同じカウンタで数える。
  - 撤去の条件: refs が 0 で、(常設でない、または Closing)
  - 撤去: DEL → (常設なら close(2)) → テーブルから外す。最後に保持を手放したスレッドが実行する
  - newGuard: エントリが無ければ作って ADD。有効な一時的ガードがあれば、常設に切り替える(ADD は呼ばない)。
              登録中・撤去中なら、終わるのを待つ
  - 生の fd の待ち: エントリが無ければ一時的なガードを作って ADD。有効なら参加して MOD。
                    登録中・撤去中なら待つ。Closing ならエラー
  - close: Closing にして、明示的な待ちと、生の fd の待ちの全員を起こす

  カーネル  data kopen  kreg(登録の世代番号) ev(溜まっている通知の世代番号)
  poller    pol : epoll_wait から受け取って、まだ処理していない通知の世代番号
  テーブル  entry : None か (gen, ph, perm, refs, ready, tick, queue, raws)
                    ph: 'R' 登録中 / 'O' 有効 / 'C' Closing
                        'F' 撤去中(一時的なガード: DEL → 外す)
                        'Z' 撤去中(close: DEL → close(2) → 外す)
  hg        明示的なガードのハンドル: None 未作成 / 世代番号 / 'X' Closed

スレッド th[i] = (kind, pc, ops, t, baton, canc)
  kind 'w' 生の fd の待ち:
    L0 テーブルを引く  AD ADD  AC 有効にする  MD MOD  W 待ち  LV 抜ける
    F1 F2 F3 撤去  RD 待ちから戻った後(読むかもしれない)  D 終了
  kind 'r' 明示的なガードの読み手(モデル 1 と同じ):
    A R S E W P L  F1 F2 F3  D
作成と close を行うスレッド cr:
    n0 開始前  n1 テーブルを引く  nA ADD  nC 有効にする  live 作成済み
    k1 k2 k3 撤去  kw Closed の合図を待つ  kD 終了

variant(わざと壊した設計):
  no_perm_check   : 最後の生の待ちが抜ける時、常設かどうかを見ずに撤去する
  promote_retiring: newGuard が、撤去中のガードも常設に切り替える
  raw_not_counted : 常設のガードでは、生の待ちを保持の数に入れない
  no_mod          : 既存のガードに参加する時に MOD を呼ばない
  close_no_wake_raw: close が、生の fd の待ちを起こさない
"""
from collections import namedtuple
from explore import explore, report, print_trace

S = namedtuple('S', 'data budget ev pol kreg kopen entry gen hg sig th cr')
E = namedtuple('E', 'gen ph perm refs ready tick queue raws')


def make_init(raws, readers, ops, arrivals, cancels, create=True, close=True, rops=1, data0=0):
    th = tuple(('w', 'L0', ops, 0, False, cancels) for _ in range(raws)) + \
         tuple(('r', 'A', rops, 0, False, cancels) for _ in range(readers))
    return S(data=data0, budget=arrivals, ev=None, pol=None, kreg=None, kopen=True,
             entry=None, gen=1, hg=None, sig=(False,) * len(th), th=th,
             cr=('n0', close) if create else None)


def set_th(s, i, **kw):
    kind, pc, ops, t, baton, canc = s.th[i]
    d = dict(pc=pc, ops=ops, t=t, baton=baton, canc=canc)
    d.update(kw)
    new = (kind, d['pc'], d['ops'], d['t'], d['baton'], d['canc'])
    return s._replace(th=s.th[:i] + (new,) + s.th[i + 1:])


def set_sig(s, ids, v):
    sig = list(s.sig)
    for i in ids:
        sig[i] = v
    return s._replace(sig=tuple(sig))


def ent(s, **kw):
    return s._replace(entry=s.entry._replace(**kw))


def wake_head(s):
    e = s.entry
    if e.ph != 'O' or not e.queue:
        return s
    return set_sig(ent(s, queue=e.queue[1:]), (e.queue[0],), True)


def make_step(variant=None, strong_edge=False, split_poller=True):
    def fin_step(s, stage):
        """撤去の 1 手。(ラベル, 次の状態 or 違反, 次の段階 or None)。"""
        e = s.entry
        if stage == 1:
            if not s.kopen:
                return "DEL", '閉じた fd に epoll_ctl', None
            if s.kreg is None:
                return "DEL", 'DEL が ENOENT', None
            return "DEL", s._replace(kreg=None, ev=None), 2 if e.ph == 'Z' else 3
        if stage == 2:
            if not s.kopen:
                return "close(2)", '二重の close(2)', None
            return "close(2)", s._replace(kopen=False), 3
        ns = s._replace(entry=None)
        if e.ph == 'Z':
            ns = ns._replace(hg='X')
        return "テーブルから外す", ns, None

    def release(s, counted=True):
        """保持を 1 つ手放す。(次の状態, 撤去を始めるか)。"""
        e = s.entry
        refs = e.refs - 1 if counted else e.refs
        ph = e.ph
        if refs == 0 and e.ph == 'C':
            ph = 'Z'
        elif refs == 0 and e.ph == 'O' and (not e.perm or variant == 'no_perm_check'):
            ph = 'F'
        return ent(s, refs=refs, ph=ph), ph != e.ph

    def notify(s, gen):
        e = s.entry
        if e is None or e.gen != gen:
            return s, False
        ns = ent(s, ready=True, tick=e.tick + 1, raws=())
        ns = set_sig(ns, e.raws, True)
        return wake_head(ns), True

    def invariant(s):
        e = s.entry
        if variant == 'raw_not_counted':
            return None
        held = 0
        for kind, pc, *_ in s.th:
            if kind == 'w' and pc in ('AD', 'AC', 'MD', 'W', 'LV'):
                held += 1
            if kind == 'r' and pc in ('R', 'S', 'E', 'W', 'P', 'L'):
                held += 1
        if (e.refs if e else 0) != held:
            return '参照カウントの不整合'
        if e and e.ph == 'O' and not e.perm and e.refs == 0:
            return '待ちのいない一時的なガードが残る'
        return None

    def step(s):
        bad = invariant(s)
        if bad:
            return [("不変条件", 'sys', bad)]
        trs = []
        e = s.entry

        # --- 環境: データの到着 ---
        if s.budget > 0 and s.kopen:
            ev = s.ev
            if s.kreg is not None and (strong_edge or s.data == 0):
                ev = s.kreg
            trs.append(("到着", 'env', s._replace(data=s.data + 1, budget=s.budget - 1, ev=ev)))

        # --- poller ---
        if split_poller:
            if s.ev is not None and s.pol is None:
                trs.append(("poller: epoll_wait が通知を返す", 'sys', s._replace(pol=s.ev, ev=None)))
            if s.pol is not None:
                ns, hit = notify(s._replace(pol=None), s.pol)
                trs.append(("poller: 通知を配る" if hit else "poller: 世代が合わない通知を捨てる", 'sys', ns))
        elif s.ev is not None:
            ns, hit = notify(s._replace(ev=None), s.ev)
            trs.append(("poller: 通知を配る" if hit else "poller: 世代が合わない通知を捨てる", 'sys', ns))

        # --- 作成と close ---
        if s.cr is not None:
            pc, do_close = s.cr
            n = "C"
            if pc == 'n0':
                trs.append((f"{n}: newGuard を始める", 'env', s._replace(cr=('n1', do_close))))
            elif pc == 'n1':
                if e is None:
                    ns = s._replace(entry=E(s.gen, 'R', True, 0, False, 0, (), ()), gen=s.gen + 1)
                    trs.append((f"{n}: 常設のガードを作ってテーブルに入れる", 'sys', ns._replace(cr=('nA', do_close))))
                elif (e.ph == 'O' or (e.ph == 'F' and variant == 'promote_retiring')) and not e.perm:
                    ns = ent(s, perm=True)._replace(hg=e.gen, cr=('live', do_close))
                    trs.append((f"{n}: 一時的なガードを常設に切り替える", 'sys', ns))
            elif pc == 'nA':
                if s.kreg is not None:
                    trs.append((f"{n}: ADD が EEXIST", 'sys', 'ADD が EEXIST'))
                else:
                    ns = s._replace(kreg=e.gen, ev=e.gen if s.data > 0 else s.ev)
                    trs.append((f"{n}: ADD", 'sys', ns._replace(cr=('nC', do_close))))
            elif pc == 'nC':
                trs.append((f"{n}: ガードを有効にする", 'sys',
                            ent(s, ph='O')._replace(hg=e.gen, cr=('live', do_close))))
            elif pc == 'live' and do_close:
                fin = e.refs == 0
                woken = e.queue if variant == 'close_no_wake_raw' else e.queue + e.raws
                ns = ent(s, ph='Z' if fin else 'C', queue=(),
                         raws=e.raws if variant == 'close_no_wake_raw' else ())
                ns = set_sig(ns, woken, True)
                trs.append((f"{n}: close({'撤去中' if fin else 'Closing'} にして全員を起こす)", 'env',
                            ns._replace(cr=('k1' if fin else 'kw', do_close))))
            elif pc in ('k1', 'k2', 'k3'):
                lab, ns, nst = fin_step(s, int(pc[1]))
                if isinstance(ns, str):
                    trs.append((f"{n}: {lab}", 'sys', ns))
                else:
                    trs.append((f"{n}: {lab}", 'sys', ns._replace(cr=(f"k{nst}" if nst else 'kw', do_close))))
            elif pc == 'kw' and s.hg == 'X':
                trs.append((f"{n}: Closed の合図を受けて戻る", 'sys', s._replace(cr=('kD', do_close))))

        for i, (kind, pc, ops, t, baton, canc) in enumerate(s.th):
            n = f"{'W' if kind == 'w' else 'T'}{i}"

            def after(ops=ops, t=t):
                """抜けた(撤去を終えた)後の行き先。"""
                if kind == 'w':
                    return 'RD' if t else ('L0' if ops > 0 else 'D')
                return 'A' if ops > 0 else 'D'

            # --- 撤去(どちらの種類のスレッドも実行しうる) ---
            if pc in ('F1', 'F2', 'F3'):
                lab, ns, nst = fin_step(s, int(pc[1]))
                if isinstance(ns, str):
                    trs.append((f"{n}: {lab}", 'sys', ns))
                else:
                    trs.append((f"{n}: {lab}", 'sys', set_th(ns, i, pc=f"F{nst}" if nst else after())))
                continue

            # ================= 生の fd の待ち =================
            if kind == 'w':
                if pc == 'L0':
                    if e is None:
                        ns = set_sig(s, (i,), False)
                        ns = ns._replace(entry=E(s.gen, 'R', False, 1, False, 0, (), (i,)), gen=s.gen + 1)
                        trs.append((f"{n}: 一時的なガードを作ってテーブルに入れる", 'sys', set_th(ns, i, pc='AD')))
                    elif e.ph == 'O':
                        counted = not (variant == 'raw_not_counted' and e.perm)
                        ns = set_sig(s, (i,), False)
                        ns = ent(ns, refs=e.refs + (1 if counted else 0), raws=e.raws + (i,))
                        to = 'W' if variant == 'no_mod' else 'MD'
                        trs.append((f"{n}: 既存のガードに参加", 'sys', set_th(ns, i, pc=to, baton=not counted)))
                    elif e.ph == 'C':
                        trs.append((f"{n}: Closing なのでエラーで戻る", 'sys', set_th(s, i, pc='D', ops=0)))
                    elif canc > 0:
                        trs.append((f"{n}: 参加待ちの最中に非同期例外", 'env',
                                    set_th(s, i, pc='D', ops=0, canc=canc - 1)))

                elif pc == 'AD':
                    if not s.kopen:
                        trs.append((f"{n}: ADD が EBADF。エントリを外してエラーで戻る", 'sys',
                                    set_th(s._replace(entry=None), i, pc='D', ops=0)))
                    elif s.kreg is not None:
                        trs.append((f"{n}: ADD が EEXIST", 'sys', 'ADD が EEXIST'))
                    else:
                        ns = s._replace(kreg=e.gen, ev=e.gen if s.data > 0 else s.ev)
                        trs.append((f"{n}: ADD", 'sys', set_th(ns, i, pc='AC')))

                elif pc == 'AC':
                    trs.append((f"{n}: ガードを有効にする", 'sys', set_th(ent(s, ph='O'), i, pc='W')))

                elif pc == 'MD':
                    if not s.kopen:
                        trs.append((f"{n}: 閉じた fd に MOD", 'sys', '閉じた fd に epoll_ctl'))
                    elif s.kreg is None:
                        trs.append((f"{n}: MOD が ENOENT", 'sys', 'MOD が ENOENT'))
                    else:
                        ns = s._replace(ev=s.kreg if s.data > 0 else s.ev)
                        trs.append((f"{n}: MOD", 'sys', set_th(ns, i, pc='W')))

                elif pc == 'W':
                    # baton は、ここでは「保持の数に入っていない」の印(variant raw_not_counted)
                    if s.sig[i]:
                        gone = e is None or e.ph != 'O'
                        if baton:
                            trs.append((f"{n}: 起きる", 'sys',
                                        set_th(s, i, pc='RD' if not gone else 'D', ops=ops - 1, baton=False)))
                        elif gone:
                            trs.append((f"{n}: 起きて Closing を見る", 'sys', set_th(s, i, pc='LV', ops=0, t=0)))
                        else:
                            trs.append((f"{n}: 起きる", 'sys', set_th(s, i, pc='LV', ops=ops - 1, t=1)))
                    if canc > 0 and not baton:
                        ns = ent(s, raws=tuple(w for w in e.raws if w != i))
                        trs.append((f"{n}: 待ちの最中に非同期例外", 'env',
                                    set_th(ns, i, pc='LV', ops=0, t=0, canc=canc - 1)))

                elif pc == 'LV':
                    ns, retire = release(s)
                    if retire:
                        trs.append((f"{n}: 抜ける(最後の保持。撤去中にする)", 'sys', set_th(ns, i, pc='F1')))
                    else:
                        trs.append((f"{n}: 抜ける", 'sys', set_th(ns, i, pc=after())))

                elif pc == 'RD':
                    to = 'L0' if ops > 0 else 'D'
                    if s.kopen and s.data > 0:
                        trs.append((f"{n}: 1 単位読む", 'sys',
                                    set_th(s._replace(data=s.data - 1), i, pc=to, t=0)))
                    trs.append((f"{n}: 読まずに戻る", 'sys', set_th(s, i, pc=to, t=0)))
                continue

            # ================= 明示的なガードの読み手 =================
            if canc > 0 and pc in ('S', 'W'):
                ns = s
                if i in e.queue:
                    ns = ent(ns, queue=tuple(x for x in e.queue if x != i))
                    held = False
                else:
                    held = baton or pc == 'W'
                if held and ns.entry.ready:
                    ns = wake_head(ns)
                trs.append((f"{n}: 非同期例外で抜ける", 'env',
                            set_th(ns, i, pc='L', ops=0, baton=False, canc=canc - 1)))

            if pc == 'A':
                if s.hg == 'X':
                    trs.append((f"{n}: 保持に失敗(閉じている)", 'sys', set_th(s, i, pc='D')))
                elif s.hg is not None:
                    if e is None or e.gen != s.hg:
                        trs.append((f"{n}: ハンドルのガードがテーブルに無い", 'sys', 'ハンドルのガードが撤去された'))
                    elif e.ph == 'O':
                        trs.append((f"{n}: 保持を取る", 'sys', set_th(ent(s, refs=e.refs + 1), i, pc='R')))
                    else:
                        trs.append((f"{n}: 保持に失敗(閉じている)", 'sys', set_th(s, i, pc='D')))

            elif pc == 'R':
                trs.append((f"{n}: tick を読む", 'sys', set_th(s, i, pc='S', t=e.tick)))

            elif pc == 'S':
                if not s.kopen:
                    trs.append((f"{n}: 閉じた fd にシステムコール", 'sys', '閉じた後の利用'))
                elif s.data > 0:
                    trs.append((f"{n}: システムコール成功", 'sys',
                                set_th(s._replace(data=s.data - 1), i, pc='P')))
                else:
                    trs.append((f"{n}: システムコール EAGAIN", 'sys', set_th(s, i, pc='E')))

            elif pc == 'E':
                if e.ph != 'O':
                    trs.append((f"{n}: Closing を見て抜ける", 'sys', set_th(s, i, pc='L', ops=0)))
                elif e.tick != t:
                    trs.append((f"{n}: 新しい通知があったので、やり直す", 'sys', set_th(s, i, pc='R')))
                else:
                    q = (i,) + e.queue if baton else e.queue + (i,)
                    ns = set_sig(ent(s, ready=False, queue=q), (i,), False)
                    trs.append((f"{n}: ready を下ろして列に入る", 'sys', set_th(ns, i, pc='W', baton=False)))

            elif pc == 'W':
                if s.sig[i]:
                    if e.ph != 'O':
                        trs.append((f"{n}: 起きて Closing を見る", 'sys', set_th(s, i, pc='L', ops=0)))
                    else:
                        trs.append((f"{n}: 起きる", 'sys', set_th(s, i, pc='R', baton=True)))

            elif pc == 'P':
                ns = wake_head(s) if e.ready else s
                trs.append((f"{n}: バトンを渡す", 'sys', set_th(ns, i, pc='L', ops=ops - 1, baton=False)))

            elif pc == 'L':
                ns, retire = release(s)
                if retire:
                    trs.append((f"{n}: 解放(最後の保持。撤去中にする)", 'sys', set_th(ns, i, pc='F1')))
                else:
                    trs.append((f"{n}: 解放", 'sys', set_th(ns, i, pc=after())))

        return trs
    return step


def quiescent(s):
    v = []
    e = s.entry
    for i, (kind, pc, *_) in enumerate(s.th):
        if pc != 'W' or s.sig[i]:
            continue
        if e is None or e.ph in ('C', 'F', 'Z') or not s.kopen:
            v.append('close 後も待ち続ける')
        elif s.data > 0:
            v.append('起床の取りこぼし')
    if e is not None and e.ph in ('C', 'F', 'Z'):
        v.append('close / 撤去が終わらない')
    if e is not None and e.ph == 'R':
        v.append('登録が終わらない')
    if e is None and s.kreg is not None:
        v.append('カーネルに登録が残る')
    if e is not None and e.ph == 'O' and (s.kreg != e.gen or not s.kopen):
        v.append('有効なガードに登録が無い')
    if s.hg not in (None, 'X') and (e is None or e.gen != s.hg):
        v.append('ハンドルのガードが撤去された')
    return v


def terminal(s):
    return []


def show(s):
    ths = " ".join(f"{'W' if th[0] == 'w' else 'T'}{i}:{th[1]}{'*' if s.sig[i] else ''}"
                   for i, th in enumerate(s.th))
    e = s.entry
    es = "なし" if e is None else (f"(gen={e.gen} {e.ph} {'常設' if e.perm else '一時'} refs={e.refs} "
                                 f"ready={int(e.ready)} tick={e.tick} queue={list(e.queue)} raws={list(e.raws)})")
    return (f"data={s.data} ev={s.ev} pol={s.pol} kreg={s.kreg} kopen={int(s.kopen)} entry={es} "
            f"hg={s.hg} {ths} C:{s.cr[0] if s.cr else '-'}")


def run(name, expect_ok, variant=None, strong_edge=False, trace=True, **cfg):
    r = explore(make_init(**cfg), make_step(variant, strong_edge), quiescent, terminal)
    good = report(name, r, expect_ok)
    if trace and r.viol:
        print_trace(r, sorted(r.viol)[0], show)
    return good


def main():
    allgood = True
    print("== 設計どおり(違反なしを期待) ==")
    cfgs = [
        dict(raws=2, readers=1, ops=1, arrivals=2, cancels=0),
        dict(raws=2, readers=1, ops=1, arrivals=2, cancels=1),
        dict(raws=1, readers=2, ops=2, arrivals=2, cancels=0),
        dict(raws=1, readers=2, ops=1, arrivals=2, cancels=1),
        dict(raws=2, readers=1, ops=2, arrivals=1, cancels=0, data0=1),
        dict(raws=2, readers=1, ops=2, arrivals=2, cancels=0, close=False),
        dict(raws=3, readers=0, ops=1, arrivals=1, cancels=1),
    ]
    for cfg in cfgs:
        for strong in (False, True):
            name = " ".join(f"{k}={int(v)}" for k, v in cfg.items()) + \
                   (" 通知=到着ごと" if strong else " 通知=空→非空のみ")
            allgood &= run(name, True, strong_edge=strong, **cfg)

    print()
    print("== わざと壊した設計(違反の検出を期待) ==")
    broken = [
        ('no_perm_check', dict(raws=1, readers=1, ops=1, arrivals=1, cancels=0, close=False)),
        ('promote_retiring', dict(raws=1, readers=1, ops=1, arrivals=1, cancels=0, close=False)),
        ('raw_not_counted', dict(raws=1, readers=0, ops=1, arrivals=0, cancels=0)),
        ('no_mod', dict(raws=1, readers=0, ops=1, arrivals=1, cancels=0, close=False)),
        ('close_no_wake_raw', dict(raws=1, readers=0, ops=1, arrivals=0, cancels=0)),
    ]
    for variant, cfg in broken:
        allgood &= run(variant, False, variant=variant, **cfg)
    return allgood


if __name__ == '__main__':
    import sys
    sys.exit(0 if main() else 1)
