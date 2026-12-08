"""モデル 4: 登録のモード(未登録 / 登録中)を持つガード。

モデル 1(guard_model.py)に、次を足したもの。1 つの向きだけを扱う
(読み用と書き用の epoll を分けるので、登録は向きごとに独立している)。

  mode   : 'U' 未登録 / 'R' 登録中 / 'D' 消している最中
  cnt    : 空振り(通知が来たが列が空)が続いた回数
  pp     : poller の位置

規則:
  - 最初は未登録。epoll に登録が無いので、通知は来ない。操作は直接試す
  - EAGAIN の後、列に入るのと同じ原子的な更新で、未登録なら登録中にする。
    登録中にしたスレッドが ADD を呼ぶ(ADD は、その時点でデータがあれば通知を出す)。
    登録中、消している最中の時は、列に入るだけで、epoll_ctl を呼ばない
  - poller は、通知を受けて列が空なら cnt を増やす。待ちを起こしたら 0 に戻す。
    cnt が k に達したら、同じ原子的な更新で「消している最中」にして、保持を 1 つ取る
  - poller は DEL を呼び、その後で列を見る。空なら未登録にする。
    誰か入っていれば、登録中に戻して、自分で ADD し直す。最後に保持を手放す
  - 保持を手放して 0 になり、close が始まっていれば、poller が finalize を実行する
    (モデル 1 の「最後に保持を手放したスレッドが実行する」と同じ規則)
  - finalize の DEL は、登録中の時だけ呼ぶ

カーネルの登録を操作できるのは、常に 1 スレッドだけになる:
  未登録 → 登録中 にしたスレッド(ADD)、消している最中の poller(DEL、ADD)、finalize(DEL)

登録先の epoll は 1 つとしている。capability の間の移動は扱わない。

poller の位置(pp):
  idle 通知を待つ   pd1 DEL   pd2 列を見る   pd3 ADD し直す   pl 保持を手放す   pf1 pf2 pf3 finalize
reader の位置に AD(ADD を呼ぶ)を足した。

variant(わざと壊した設計。モデル 1 のものに加えて):
  no_deleting_state : 「消している最中」を使わず、先に未登録にしてから DEL を呼ぶ
  no_recheck        : DEL の後で列を見ずに、未登録にする
  poller_no_ref     : 消している最中に、保持を取らない
  always_del        : finalize が、未登録でも DEL を呼ぶ
"""
from collections import namedtuple
from explore import explore, report, print_trace

S = namedtuple('S', 'data budget ev reg kopen g refs ready tick queue pend sig th cl mode cnt pp')
# th[i] = (pc, ops, t, baton, canc)     cl[k] = (pc, canc)


def make_init(readers, ops, arrivals, cancels, closers=0, ccancels=0):
    th = tuple(('A', ops, 0, False, cancels) for _ in range(readers))
    return S(data=0, budget=arrivals, ev=False, reg=False, kopen=True, mode='U', cnt=0, pp='idle',
             g='O', refs=0, ready=False, tick=0, queue=(), pend=(),
             sig=(False,) * readers, th=th,
             cl=tuple(('c0', ccancels) for _ in range(closers)))


def set_th(s, i, **kw):
    pc, ops, t, baton, canc = s.th[i]
    d = dict(pc=pc, ops=ops, t=t, baton=baton, canc=canc)
    d.update(kw)
    new = (d['pc'], d['ops'], d['t'], d['baton'], d['canc'])
    return s._replace(th=s.th[:i] + (new,) + s.th[i + 1:])


def set_cl(s, k, pc, canc=None):
    o_pc, o_canc = s.cl[k]
    new = (pc, o_canc if canc is None else canc)
    return s._replace(cl=s.cl[:k] + (new,) + s.cl[k + 1:])


def set_sig(s, i, v):
    return s._replace(sig=s.sig[:i] + (v,) + s.sig[i + 1:])


def make_step(variant=None, strong_edge=False, async_wake=True, kmax=1):
    def wake(s, ids):
        """列から外したスレッドを起こす。async_wake なら、合図は後で届く。"""
        if async_wake:
            return s._replace(pend=tuple(sorted(set(s.pend) | set(ids))))
        for h in ids:
            s = set_sig(s, h, True)
        return s

    def wake_head(s):
        if not s.queue:
            return s
        h = s.queue[0]
        return wake(s._replace(queue=s.queue[1:]), (h,))

    def fin_step(s, stage):
        """finalize の 1 手。(ラベル, 次の状態 or 違反) を返す。"""
        if stage == 1:
            if s.mode == 'U' and variant != 'always_del':
                return "DEL は不要(未登録)", s
            if not s.reg:
                return "DEL", 'DEL が ENOENT'
            return "DEL", s._replace(reg=False, ev=False)
        if stage == 2:
            if not s.kopen:
                return "close(2)", '二重の close(2)'
            return "close(2)", s._replace(kopen=False)
        return "Closed にして合図", s._replace(g='X')

    def step(s):
        trs = []

        # --- 環境: データの到着 ---
        if s.budget > 0 and s.kopen:
            ev = s.ev or (s.reg and (strong_edge or s.data == 0))
            trs.append(("到着", 'env',
                        s._replace(data=s.data + 1, budget=s.budget - 1, ev=ev)))

        # --- poller ---
        if s.pp == 'idle' and s.ev and s.reg:
            ns = s._replace(ev=False, ready=True, tick=s.tick + 1)
            lab = "poller: ready を立てる"
            if ns.g == 'O':
                if ns.queue:
                    ns = wake_head(ns)._replace(cnt=0)
                    lab = "poller: ready を立て、先頭を列から外す"
                else:
                    c = ns.cnt + 1
                    if c >= kmax and ns.mode == 'R':
                        held = variant != 'poller_no_ref'
                        ns = ns._replace(cnt=0, pp='pd1', refs=ns.refs + (1 if held else 0),
                                         mode='U' if variant == 'no_deleting_state' else 'D')
                        lab = f"poller: 空振り {c} 回目。消している最中にする"
                    else:
                        ns = ns._replace(cnt=min(c, kmax))
                        lab = f"poller: 空振り {c} 回目"
            trs.append((lab, 'sys', ns))
        elif s.pp == 'pd1':
            if not s.kopen:
                trs.append(("poller: DEL", 'sys', '閉じた後の利用'))
            elif not s.reg:
                trs.append(("poller: DEL", 'sys', 'DEL が ENOENT'))
            else:
                trs.append(("poller: DEL", 'sys', s._replace(reg=False, ev=False, pp='pd2')))
        elif s.pp == 'pd2':
            if variant == 'no_deleting_state':
                trs.append(("poller: (列は見ない)", 'sys', s._replace(pp='pl')))
            elif s.g == 'O' and s.queue and variant != 'no_recheck':
                trs.append(("poller: 列に待ちがいる。登録中に戻す", 'sys', s._replace(mode='R', pp='pd3')))
            else:
                trs.append(("poller: 未登録にする", 'sys', s._replace(mode='U', pp='pl')))
        elif s.pp == 'pd3':
            if not s.kopen:
                trs.append(("poller: ADD し直す", 'sys', '閉じた後の利用'))
            else:
                trs.append(("poller: ADD し直す", 'sys',
                            s._replace(reg=True, ev=s.ev or s.data > 0, pp='pl')))
        elif s.pp == 'pl':
            if variant == 'poller_no_ref':
                trs.append(("poller: (保持は取っていない)", 'sys', s._replace(pp='idle')))
            else:
                refs = s.refs - 1
                if s.g == 'C' and refs == 0:
                    trs.append(("poller: 保持を手放す(最後の保持。Finalizing にする)", 'sys',
                                s._replace(refs=refs, g='F', pp='pf1')))
                else:
                    trs.append(("poller: 保持を手放す", 'sys', s._replace(refs=refs, pp='idle')))
        elif s.pp in ('pf1', 'pf2', 'pf3'):
            st = int(s.pp[2])
            lab, ns = fin_step(s, st)
            if isinstance(ns, str):
                trs.append((f"poller: {lab}", 'sys', ns))
            else:
                trs.append((f"poller: {lab}", 'sys', ns._replace(pp='idle' if st == 3 else f"pf{st + 1}")))

        # --- 合図の配送 ---
        for i in s.pend:
            ns = set_sig(s._replace(pend=tuple(x for x in s.pend if x != i)), i, True)
            trs.append((f"T{i} に合図が届く", 'sys', ns))

        # --- closer ---
        for k, (pc, canc) in enumerate(s.cl):
            n = f"C{k}"
            if pc == 'c0':
                if s.g == 'O':
                    fin = s.refs == 0 or variant == 'no_refcount'
                    if variant == 'closer_finalizes':
                        fin = False
                    ns = wake(s._replace(g='F' if fin else 'C', queue=()), s.queue)
                    to = 'k1' if fin else ('c1' if variant == 'closer_finalizes' else 'cw')
                    lab = "Finalizing" if fin else "Closing"
                    trs.append((f"{n}: {lab} にして全員を列から外す", 'env', set_cl(ns, k, to)))
                else:
                    trs.append((f"{n}: close(すでに始まっている)", 'env', set_cl(s, k, 'cw')))
            elif pc == 'c1':    # variant closer_finalizes のみ
                if s.refs == 0:
                    trs.append((f"{n}: 保持が 0 になったので finalize へ", 'sys',
                                set_cl(s._replace(g='F'), k, 'k1')))
                elif canc > 0:
                    trs.append((f"{n}: 待ちの最中に非同期例外", 'env', set_cl(s, k, 'cD', canc - 1)))
            elif pc in ('k1', 'k2', 'k3'):
                st = int(pc[1])
                lab, ns = fin_step(s, st)
                if isinstance(ns, str):
                    trs.append((f"{n}: {lab}", 'sys', ns))
                else:
                    trs.append((f"{n}: {lab}", 'sys', set_cl(ns, k, 'cw' if st == 3 else f"k{st + 1}")))
            elif pc == 'cw':
                if s.g == 'X':
                    trs.append((f"{n}: Closed の合図を受けて戻る", 'sys', set_cl(s, k, 'cD')))
                elif canc > 0:
                    trs.append((f"{n}: 合図を待つ最中に非同期例外", 'env', set_cl(s, k, 'cD', canc - 1)))

        # --- reader ---
        for i, (pc, ops, t, baton, canc) in enumerate(s.th):
            n = f"T{i}"

            # 非同期例外(待ちの後始末を含む)
            if canc > 0 and pc in ('R', 'S', 'E', 'E2', 'W'):
                ns = s
                if i in ns.queue:
                    ns = ns._replace(queue=tuple(x for x in ns.queue if x != i))
                    held = False
                else:
                    # 待ちの最中で列にいなければ、すでに外されている(バトンを持っている)
                    held = baton or pc == 'W'
                    ns = ns._replace(pend=tuple(x for x in ns.pend if x != i))
                if (held and variant not in ('no_cancel_pass', 'no_baton')
                        and ns.g == 'O' and ns.ready):
                    ns = wake_head(ns)
                ns = set_th(ns, i, pc='L', ops=0, baton=False, canc=canc - 1)
                trs.append((f"{n}: 非同期例外で抜ける", 'env', ns))

            if pc == 'A':
                if s.g == 'O':
                    trs.append((f"{n}: 保持を取る", 'sys',
                                set_th(s._replace(refs=s.refs + 1), i, pc='R')))
                else:
                    trs.append((f"{n}: 保持に失敗(閉じている)", 'sys', set_th(s, i, pc='D')))

            elif pc == 'R':
                trs.append((f"{n}: tick を読む", 'sys', set_th(s, i, pc='S', t=s.tick)))

            elif pc == 'S':
                if not s.kopen:
                    trs.append((f"{n}: 閉じた fd にシステムコール", 'sys', '閉じた後の利用'))
                elif s.data > 0:
                    trs.append((f"{n}: システムコール成功", 'sys',
                                set_th(s._replace(data=s.data - 1), i, pc='P')))
                else:
                    trs.append((f"{n}: システムコール EAGAIN", 'sys', set_th(s, i, pc='E')))

            elif pc == 'E' and variant == 'split_close_check':
                if s.g != 'O':
                    trs.append((f"{n}: Closing を見て抜ける", 'sys', set_th(s, i, pc='L', ops=0)))
                else:
                    trs.append((f"{n}: Closing でないことを確認", 'sys', set_th(s, i, pc='E2')))

            elif pc in ('E', 'E2'):
                if pc == 'E' and s.g != 'O':
                    trs.append((f"{n}: Closing を見て抜ける", 'sys', set_th(s, i, pc='L', ops=0)))
                elif s.tick != t and variant != 'no_tick':
                    trs.append((f"{n}: 新しい通知があったので、やり直す", 'sys', set_th(s, i, pc='R')))
                else:
                    q = (i,) + s.queue if baton else s.queue + (i,)
                    ns = set_sig(s._replace(ready=False, queue=q), i, False)
                    if s.mode == 'U':
                        trs.append((f"{n}: ready を下ろして列に入る。登録中にする", 'sys',
                                    set_th(ns._replace(mode='R'), i, pc='AD', baton=False)))
                    else:
                        trs.append((f"{n}: ready を下ろして列に入る", 'sys',
                                    set_th(ns, i, pc='W', baton=False)))

            elif pc == 'AD':
                if not s.kopen:
                    trs.append((f"{n}: ADD", 'sys', '閉じた後の利用'))
                else:
                    # すでに登録がある時(壊した設計でだけ起きる)は、EEXIST で何も変わらない
                    ev = s.ev if s.reg else (s.ev or s.data > 0)
                    trs.append((f"{n}: ADD", 'sys', set_th(s._replace(reg=True, ev=ev), i, pc='W')))

            elif pc == 'W':
                if s.sig[i]:
                    if s.g != 'O':
                        trs.append((f"{n}: 起きて Closing を見る", 'sys',
                                    set_th(s, i, pc='L', ops=0)))
                    else:
                        trs.append((f"{n}: 起きる", 'sys', set_th(s, i, pc='R', baton=True)))

            elif pc == 'P':
                ns = s
                if variant != 'no_baton' and s.g == 'O' and s.ready:
                    ns = wake_head(ns)
                trs.append((f"{n}: バトンを渡す", 'sys',
                            set_th(ns, i, pc='L', ops=ops - 1, baton=False)))

            elif pc == 'L' and variant == 'split_release':
                trs.append((f"{n}: 解放(状態を見る: {s.g})", 'sys',
                            set_th(s, i, pc='Lc' if s.g == 'C' else 'Lo')))

            elif pc in ('L', 'Lc', 'Lo'):
                refs = s.refs - 1
                saw_closing = s.g == 'C' if pc == 'L' else pc == 'Lc'
                fin = saw_closing and refs == 0 and variant != 'closer_finalizes'
                ns = s._replace(refs=refs, g='F' if fin else s.g)
                if fin:
                    trs.append((f"{n}: 解放(最後の保持。Finalizing にする)", 'sys',
                                set_th(ns, i, pc='F1')))
                else:
                    trs.append((f"{n}: 解放", 'sys', set_th(ns, i, pc='A' if ops > 0 else 'D')))

            elif pc in ('F1', 'F2', 'F3'):
                st = int(pc[1])
                lab, ns = fin_step(s, st)
                if isinstance(ns, str):
                    trs.append((f"{n}: {lab}", 'sys', ns))
                else:
                    to = ('A' if ops > 0 else 'D') if st == 3 else f"F{st + 1}"
                    trs.append((f"{n}: {lab}", 'sys', set_th(ns, i, pc=to)))

        return trs
    return step


def quiescent(s):
    v = []
    waiting = [i for i, th in enumerate(s.th) if th[0] == 'W' and not s.sig[i]]
    if waiting and s.g == 'O' and s.data > 0:
        v.append('起床の取りこぼし')
    if waiting and s.g != 'O':
        v.append('close 後も待ち続ける')
    if waiting and s.g == 'O' and not s.reg:
        v.append('登録が無いまま待ちが残る')
    if s.g == 'O' and s.mode == 'U' and s.reg:
        v.append('未登録なのに登録が残る')
    if s.pp != 'idle':
        v.append('poller が止まっている')
    if s.g in ('C', 'F'):
        v.append('close が終わらない')
    return v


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
    return (f"data={s.data} ev={int(s.ev)} reg={int(s.reg)} mode={s.mode} cnt={s.cnt} pp={s.pp} "
            f"g={s.g} refs={s.refs} ready={int(s.ready)} "
            f"tick={s.tick} queue={list(s.queue)} pend={list(s.pend)} {ths} {cls}")


def run(name, expect_ok, variant=None, strong_edge=False, async_wake=True, trace=True, k=1, **cfg):
    r = explore(make_init(**cfg), make_step(variant, strong_edge, async_wake, k), quiescent, terminal,
                max_states=8_000_000)
    good = report(name, r, expect_ok)
    if trace and r.viol:
        print_trace(r, sorted(r.viol)[0], show)
    return good


def main():
    allgood = True
    print("== 設計どおり(違反なしを期待) ==")
    cfgs = [
        dict(readers=1, ops=3, arrivals=3, cancels=0),
        dict(readers=2, ops=2, arrivals=3, cancels=0),
        dict(readers=2, ops=2, arrivals=3, cancels=0, k=2),
        dict(readers=3, ops=1, arrivals=3, cancels=0),
        dict(readers=2, ops=2, arrivals=2, cancels=1),
        dict(readers=1, ops=2, arrivals=3, cancels=0, closers=1, ccancels=1),
        dict(readers=2, ops=2, arrivals=2, cancels=0, closers=1, ccancels=0),
        dict(readers=2, ops=1, arrivals=2, cancels=1, closers=1, ccancels=1),
        dict(readers=2, ops=1, arrivals=2, cancels=0, closers=2, ccancels=0),
    ]
    for cfg in cfgs:
        for strong in (False, True):
            name = " ".join(f"{k}={int(v)}" for k, v in cfg.items()) + \
                   (" 通知=到着ごと" if strong else " 通知=空→非空のみ")
            allgood &= run(name, True, strong_edge=strong, **cfg)

    print()
    print("== わざと壊した設計(違反の検出を期待) ==")
    broken = [
        ('no_tick', dict(readers=2, ops=2, arrivals=3, cancels=0)),
        ('no_baton', dict(readers=2, ops=1, arrivals=2, cancels=0)),
        ('no_cancel_pass', dict(readers=2, ops=1, arrivals=2, cancels=1)),
        ('split_close_check', dict(readers=1, ops=1, arrivals=0, cancels=0, closers=1)),
        ('no_refcount', dict(readers=1, ops=1, arrivals=1, cancels=0, closers=1)),
        ('split_release', dict(readers=1, ops=1, arrivals=1, cancels=0, closers=1)),
        ('no_deleting_state', dict(readers=1, ops=3, arrivals=3, cancels=0)),
        ('no_recheck', dict(readers=1, ops=3, arrivals=3, cancels=0)),
        ('poller_no_ref', dict(readers=1, ops=2, arrivals=2, cancels=0, closers=1)),
        ('always_del', dict(readers=1, ops=1, arrivals=1, cancels=0, closers=1)),
    ]
    for variant, cfg in broken:
        allgood &= run(variant, False, variant=variant, strong_edge=True, **cfg)
    return allgood


if __name__ == '__main__':
    import sys
    sys.exit(0 if main() else 1)
