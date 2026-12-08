"""モデル 1: 明示的なガードの状態管理(設計書 4.3、4.5、4.8 節)。

close の形は、試作(guarded-io の Core.hs)に合わせている。
  - closeGuard: Open なら、保持が 0 の時は Finalizing、そうでなければ Closing にして、
    待ちの全員を起こす。Finalizing にしたスレッドが finalize を実行する。
    その後、Closed の合図を待つ(この待ちは非同期例外で抜けられる)
  - 解放: 保持を 1 つ減らす。Closing で 0 になったら Finalizing にして、finalize を実行する
  - finalize: DEL → close(2) → Closed にして合図。3 つの別々の手順
  - 起こす操作: 列から外すのと、相手に合図を届けるのは、別々の手順(async_wake)

読み側だけを扱う。登場するもの:
  カーネル  data   : fd のバッファにある単位の数(接続、データグラム)
            ev     : epoll に溜まっている通知(edge-triggered)
            reg    : epoll への登録があるか
            kopen  : fd が開いているか
  ガード    g      : 'O' Open / 'C' Closing / 'F' Finalizing / 'X' Closed
            refs   : 共有の保持の数
            ready, tick, queue : 読み枠(ready フラグ、通知の番号、待ちの列)
            pend   : 列から外されたが、まだ合図が届いていないスレッド
            sig[t] : スレッド t に合図が届いたか
  reader    1 回の操作 = 保持 → (試す → EAGAIN なら待つ)の繰り返し → バトン渡し → 解放
  poller    通知を受けて ready を立て、列の先頭を起こす
  closer    複数いてよい。2 人目以降は、Closed の合図を待つだけ
  環境      データの到着、reader と closer への非同期例外、close の開始

reader の位置(pc):
  A 保持を取る          R tick を読む        S システムコール(recv / accept)
  E EAGAIN の後の処理   W 待ち               P 成功後のバトン渡し
  L 解放                F1 F2 F3 finalize    D 終了
closer の位置:
  c0 開始前   k1 k2 k3 finalize   cw 合図を待つ   cD 終了

variant(わざと壊した設計。検査が違反を見つけることの確認用):
  no_tick           : EAGAIN の時、通知の番号を見ずに ready を下ろす
  no_baton          : 成功した後、次のスレッドを起こさない
  no_cancel_pass    : 起こされたスレッドが例外で抜ける時、次のスレッドを起こさない
  split_close_check : 「Closing の確認」と「列に入る」を別々の原子的な操作にする
  no_refcount       : close が refs を待たずに finalize を実行する
  closer_finalizes  : (以前のモデルの形)closer が refs が 0 になるのを待って finalize を実行する
  split_release     : 解放で、「状態を見る」と「保持を減らす」を別々の原子的な操作にする
"""
from collections import namedtuple
from explore import explore, report, print_trace

S = namedtuple('S', 'data budget ev reg kopen g refs ready tick queue pend sig th cl')
# th[i] = (pc, ops, t, baton, canc)     cl[k] = (pc, canc)


def make_init(readers, ops, arrivals, cancels, closers=0, ccancels=0):
    th = tuple(('A', ops, 0, False, cancels) for _ in range(readers))
    return S(data=0, budget=arrivals, ev=False, reg=True, kopen=True,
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


def make_step(variant=None, strong_edge=False, async_wake=True):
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
        if s.ev and s.reg:
            ns = s._replace(ev=False, ready=True, tick=s.tick + 1)
            if ns.g == 'O':
                ns = wake_head(ns)
            trs.append(("poller: ready を立て、先頭を列から外す", 'sys', ns))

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
                    trs.append((f"{n}: ready を下ろして列に入る", 'sys',
                                set_th(ns, i, pc='W', baton=False)))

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
    return (f"data={s.data} ev={int(s.ev)} g={s.g} refs={s.refs} ready={int(s.ready)} "
            f"tick={s.tick} queue={list(s.queue)} pend={list(s.pend)} {ths} {cls}")


def run(name, expect_ok, variant=None, strong_edge=False, async_wake=True, trace=True, **cfg):
    r = explore(make_init(**cfg), make_step(variant, strong_edge, async_wake), quiescent, terminal)
    good = report(name, r, expect_ok)
    if trace and r.viol:
        print_trace(r, sorted(r.viol)[0], show)
    return good


def main():
    allgood = True
    print("== 設計どおり(違反なしを期待) ==")
    cfgs = [
        dict(readers=2, ops=2, arrivals=3, cancels=0),
        dict(readers=3, ops=1, arrivals=3, cancels=0),
        dict(readers=3, ops=1, arrivals=2, cancels=1),
        dict(readers=2, ops=2, arrivals=2, cancels=1, closers=1, ccancels=1),
        dict(readers=2, ops=1, arrivals=2, cancels=1, closers=2, ccancels=1),
        dict(readers=3, ops=1, arrivals=2, cancels=0, closers=1, ccancels=1),
        dict(readers=2, ops=2, arrivals=2, cancels=0, closers=2, ccancels=0),
    ]
    for cfg in cfgs:
        for strong in (False, True):
            name = " ".join(f"{k}={int(v)}" for k, v in cfg.items()) + \
                   (" 通知=到着ごと" if strong else " 通知=空→非空のみ")
            allgood &= run(name, True, strong_edge=strong, **cfg)

    print()
    print("== わざと壊した設計(違反の検出を期待) ==")
    broken = [
        ('no_tick', dict(readers=2, ops=1, arrivals=2, cancels=0)),
        ('no_baton', dict(readers=2, ops=1, arrivals=2, cancels=0)),
        ('no_cancel_pass', dict(readers=2, ops=1, arrivals=2, cancels=1)),
        ('split_close_check', dict(readers=1, ops=1, arrivals=0, cancels=0, closers=1)),
        ('no_refcount', dict(readers=1, ops=1, arrivals=1, cancels=0, closers=1)),
        ('closer_finalizes', dict(readers=1, ops=1, arrivals=0, cancels=0, closers=1, ccancels=1)),
        ('split_release', dict(readers=1, ops=1, arrivals=1, cancels=0, closers=1)),
    ]
    for variant, cfg in broken:
        allgood &= run(variant, False, variant=variant, **cfg)
    return allgood


if __name__ == '__main__':
    import sys
    sys.exit(0 if main() else 1)
