"""モデル 2: 生の fd の待ちと、一時的なガード(設計書 5.3 節)。

1 つの fd 番号に対して、複数のスレッドが threadWaitRead 相当の待ちを行う。
待ちは level の意味(「いま読めるなら起こされる」)を期待する。

  カーネル  data  : バッファにある単位の数
            kreg  : epoll への登録(None か、登録時の世代番号)
            ev    : epoll に溜まっている通知(None か、登録の世代番号)
  テーブル  entry : None か (gen, cnt, st, waiters)
                    st: 'R' 登録中 / 'A' 有効 / 'T' 撤去中
  waiter    L0 テーブルを引く(無ければ作る、あれば参加する)
            AD ADD   AC 有効にする   MD MOD
            W  待ち  RD 起きた後(読むかもしれない)
            LV 抜ける  DL DEL  RM テーブルから外す  D 終了
  poller    通知の世代番号がテーブルと合えば、待っている全員を起こす
  環境      データの到着、waiter への非同期例外(待ちの最中と、参加待ちの最中)

variant(わざと壊した設計):
  no_retiring    : 「撤去中」を置かず、先にテーブルから外してから DEL する
  no_mod         : 既存のガードに参加する時に MOD を呼ばない
  no_registering : 「登録中」を置かず、ADD の前から参加できる
"""
from collections import namedtuple
from explore import explore, report, print_trace

S = namedtuple('S', 'data budget ev kreg entry gen sig th')
# th[i] = (pc, ops, canc)


def make_init(waiters, ops, arrivals, cancels, data0=0):
    th = tuple(('L0', ops, cancels) for _ in range(waiters))
    return S(data=data0, budget=arrivals, ev=None, kreg=None, entry=None, gen=1,
             sig=(False,) * waiters, th=th)


def set_th(s, i, pc, ops=None, canc=None):
    o_pc, o_ops, o_canc = s.th[i]
    new = (pc, o_ops if ops is None else ops, o_canc if canc is None else canc)
    return s._replace(th=s.th[:i] + (new,) + s.th[i + 1:])


def set_sig(s, i, v):
    return s._replace(sig=s.sig[:i] + (v,) + s.sig[i + 1:])


def make_step(variant=None, strong_edge=False):
    def nxt(ops):
        return 'L0' if ops > 0 else 'D'

    def step(s):
        trs = []

        if s.budget > 0:
            ev = s.ev
            if s.kreg is not None and (strong_edge or s.data == 0):
                ev = s.kreg
            trs.append(("到着", 'env', s._replace(data=s.data + 1, budget=s.budget - 1, ev=ev)))

        if s.ev is not None:
            ns = s._replace(ev=None)
            if s.entry is not None and s.entry[0] == s.ev:
                gen, cnt, st, ws = s.entry
                for w in ws:
                    ns = set_sig(ns, w, True)
                ns = ns._replace(entry=(gen, cnt, st, ()))
                trs.append(("poller: 全員を起こす", 'sys', ns))
            else:
                trs.append(("poller: 世代が合わない通知を捨てる", 'sys', ns))

        for i, (pc, ops, canc) in enumerate(s.th):
            n = f"T{i}"

            if pc == 'L0':
                if s.entry is None:
                    ns = set_sig(s, i, False)
                    st = 'A' if variant == 'no_registering' else 'R'
                    ns = ns._replace(entry=(s.gen, 1, st, (i,)), gen=s.gen + 1)
                    trs.append((f"{n}: ガードを作ってテーブルに入れる", 'sys', set_th(ns, i, 'AD')))
                else:
                    gen, cnt, st, ws = s.entry
                    if st == 'A':
                        ns = set_sig(s, i, False)
                        ns = ns._replace(entry=(gen, cnt + 1, st, ws + (i,)))
                        to = 'W' if variant == 'no_mod' else 'MD'
                        trs.append((f"{n}: 既存のガードに参加", 'sys', set_th(ns, i, to)))
                    elif canc > 0:
                        trs.append((f"{n}: 参加待ちの最中に非同期例外", 'env',
                                    set_th(s, i, 'D', ops=0, canc=canc - 1)))

            elif pc == 'AD':
                gen = s.entry[0]
                if s.kreg is not None:
                    trs.append((f"{n}: ADD が EEXIST", 'sys', 'ADD が EEXIST'))
                    trs.append((f"{n}: ADD が EEXIST(そのまま続行)", 'sys', set_th(s, i, 'AC')))
                else:
                    ns = s._replace(kreg=gen, ev=gen if s.data > 0 else s.ev)
                    trs.append((f"{n}: ADD", 'sys', set_th(ns, i, 'AC')))

            elif pc == 'AC':
                gen, cnt, st, ws = s.entry
                ns = s._replace(entry=(gen, cnt, 'A', ws))
                trs.append((f"{n}: ガードを有効にする", 'sys', set_th(ns, i, 'W')))

            elif pc == 'MD':
                if s.kreg is None:
                    trs.append((f"{n}: MOD が ENOENT", 'sys', 'MOD が ENOENT'))
                    trs.append((f"{n}: MOD が ENOENT(そのまま続行)", 'sys', set_th(s, i, 'W')))
                else:
                    ns = s._replace(ev=s.kreg if s.data > 0 else s.ev)
                    trs.append((f"{n}: MOD", 'sys', set_th(ns, i, 'W')))

            elif pc == 'W':
                if s.sig[i]:
                    trs.append((f"{n}: 起きる", 'sys', set_th(s, i, 'RD')))
                if canc > 0:
                    gen, cnt, st, ws = s.entry
                    ns = s._replace(entry=(gen, cnt, st, tuple(w for w in ws if w != i)))
                    trs.append((f"{n}: 待ちの最中に非同期例外", 'env',
                                set_th(ns, i, 'LV', ops=0, canc=canc - 1)))

            elif pc == 'RD':
                if s.data > 0:
                    trs.append((f"{n}: 1 単位読む", 'sys',
                                set_th(s._replace(data=s.data - 1), i, 'LV', ops=ops - 1)))
                trs.append((f"{n}: 読まずに戻る", 'sys', set_th(s, i, 'LV', ops=ops - 1)))

            elif pc == 'LV':
                gen, cnt, st, ws = s.entry
                if cnt > 1:
                    ns = s._replace(entry=(gen, cnt - 1, st, ws))
                    trs.append((f"{n}: 抜ける(ほかの待ちが残る)", 'sys', set_th(ns, i, nxt(ops))))
                elif variant == 'no_retiring':
                    trs.append((f"{n}: 最後の待ちとして、テーブルから外す", 'sys',
                                set_th(s._replace(entry=None), i, 'DL')))
                else:
                    ns = s._replace(entry=(gen, 0, 'T', ws))
                    trs.append((f"{n}: 最後の待ちとして、撤去中にする", 'sys', set_th(ns, i, 'DL')))

            elif pc == 'DL':
                to = nxt(ops) if variant == 'no_retiring' else 'RM'
                if s.kreg is None:
                    trs.append((f"{n}: DEL が ENOENT", 'sys', 'DEL が ENOENT'))
                    trs.append((f"{n}: DEL が ENOENT(そのまま続行)", 'sys', set_th(s, i, to)))
                else:
                    trs.append((f"{n}: DEL", 'sys', set_th(s._replace(kreg=None, ev=None), i, to)))

            elif pc == 'RM':
                trs.append((f"{n}: テーブルから外す", 'sys',
                            set_th(s._replace(entry=None), i, nxt(ops))))

        return trs
    return step


def quiescent(s):
    v = []
    if s.data > 0 and any(th[0] == 'W' and not s.sig[i] for i, th in enumerate(s.th)):
        v.append('起床の取りこぼし')
    if any(th[0] == 'L0' for th in s.th) and s.entry is not None:
        v.append('参加待ちが終わらない')
    return v


def terminal(s):
    v = []
    if all(th[0] == 'D' for th in s.th):
        if s.entry is not None:
            v.append('テーブルにエントリが残る')
        if s.kreg is not None:
            v.append('カーネルに登録が残る')
    return v


def show(s):
    ths = " ".join(f"T{i}:{th[0]}{'*' if s.sig[i] else ''}" for i, th in enumerate(s.th))
    return f"data={s.data} ev={s.ev} kreg={s.kreg} entry={s.entry} {ths}"


def run(name, expect_ok, variant=None, strong_edge=False, trace=True, **cfg):
    r = explore(make_init(**cfg), make_step(variant, strong_edge), quiescent, terminal)
    good = report(name, r, expect_ok)
    if trace and r.viol:
        for k in sorted(r.viol):
            print_trace(r, k, show)
    return good


def main():
    allgood = True
    print("== 設計どおり(違反なしを期待) ==")
    cfgs = [
        dict(waiters=2, ops=2, arrivals=2, cancels=0),
        dict(waiters=2, ops=2, arrivals=2, cancels=1),
        dict(waiters=3, ops=1, arrivals=2, cancels=1),
        dict(waiters=3, ops=2, arrivals=2, cancels=0),
        dict(waiters=3, ops=1, arrivals=1, cancels=0, data0=1),
    ]
    for cfg in cfgs:
        for strong in (False, True):
            name = " ".join(f"{k}={int(v)}" for k, v in cfg.items()) + \
                   (" 通知=到着ごと" if strong else " 通知=空→非空のみ")
            allgood &= run(name, True, strong_edge=strong, **cfg)

    print()
    print("== わざと壊した設計(違反の検出を期待) ==")
    broken = [
        ('no_retiring', dict(waiters=2, ops=1, arrivals=1, cancels=1)),
        ('no_mod', dict(waiters=2, ops=1, arrivals=2, cancels=0)),
        ('no_registering', dict(waiters=2, ops=1, arrivals=1, cancels=0)),
    ]
    for variant, cfg in broken:
        allgood &= run(variant, False, variant=variant, **cfg)
    return allgood


if __name__ == '__main__':
    import sys
    sys.exit(0 if main() else 1)
