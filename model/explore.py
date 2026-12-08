"""明示的な状態の全探索(幅優先)。

step(state) は遷移のリスト [(label, kind, next)] を返す。
  kind: 'sys' = 設計した側(スレッド、poller)の遷移
        'env' = 環境の遷移(データの到着、非同期例外、close の開始)。起きるとは限らない
  next: 次の状態。文字列なら、その遷移自体が違反(違反の種類)

検査するもの:
  - 遷移が返す違反
  - quiescent(s): 'sys' の遷移が 1 つも無い状態で呼ぶ。違反の種類のリストを返す
  - terminal(s):  遷移が 1 つも無い状態で呼ぶ
  - 状態グラフの閉路(あれば、終わらない実行がありうる)

違反は種類ごとに、最初に見つけた 1 つ(幅優先なので最短の手順)を残す。
"""
from collections import deque


class Result:
    def __init__(self):
        self.states = []
        self.parent = []
        self.viol = {}      # 種類 -> (状態の番号, 最後の遷移のラベル or None)
        self.cycle = False

    def trace(self, kind):
        i, last = self.viol[kind]
        path = []
        j = i
        while self.parent[j] is not None:
            j, label = self.parent[j]
            path.append(label)
        path.reverse()
        if last is not None:
            path.append(last + "   <== 違反")
        return path, self.states[i]


def explore(init, step, quiescent, terminal, max_states=3_000_000):
    r = Result()
    ids = {init: 0}
    r.states.append(init)
    r.parent.append(None)
    succ = []
    q = deque([0])
    while q:
        i = q.popleft()
        s = r.states[i]
        trs = step(s)
        out = []
        has_sys = False
        for label, kind, ns in trs:
            if isinstance(ns, str):
                r.viol.setdefault(ns, (i, label))
                continue
            if kind == 'sys':
                has_sys = True
            j = ids.get(ns)
            if j is None:
                j = len(r.states)
                if j >= max_states:
                    raise RuntimeError("状態数が上限を超えた")
                ids[ns] = j
                r.states.append(ns)
                r.parent.append((i, label))
                q.append(j)
            out.append(j)
        succ.append(out)
        if not has_sys:
            for k in quiescent(s):
                r.viol.setdefault(k, (i, None))
        if not out:
            for k in terminal(s):
                r.viol.setdefault(k, (i, None))

    # 閉路の検査(Kahn のアルゴリズム)
    n = len(r.states)
    indeg = [0] * n
    for out in succ:
        for j in out:
            indeg[j] += 1
    q = deque(i for i in range(n) if indeg[i] == 0)
    seen = 0
    while q:
        i = q.popleft()
        seen += 1
        for j in succ[i]:
            indeg[j] -= 1
            if indeg[j] == 0:
                q.append(j)
    r.cycle = seen != n
    return r


def report(name, r, expect_ok, show=lambda s: str(s)):
    kinds = sorted(r.viol)
    if r.cycle:
        kinds.append('閉路')
    ok = not kinds
    mark = "OK  " if ok == expect_ok else "想定外"
    verdict = "違反なし" if ok else "違反: " + ", ".join(kinds)
    print(f"[{mark}] {name}: 状態数 {len(r.states)}, {verdict}")
    return ok == expect_ok


def print_trace(r, kind, show=lambda s: str(s)):
    path, s = r.trace(kind)
    print(f"    --- 反例({kind})、{len(path)} 手 ---")
    for k, label in enumerate(path, 1):
        print(f"    {k:2}. {label}")
    print(f"    最後の状態: {show(s)}")
