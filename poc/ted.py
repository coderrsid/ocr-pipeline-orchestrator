"""Zhang-Shasha tree edit distance (spike). Node = (label, text, children)."""
import time, random

def _prep(root):
    labels, lmd, out = [], [], []
    def walk(n):
        first = None
        for c in n[2]:
            k = walk(c)
            if first is None: first = k
        labels.append(n); idx = len(labels) - 1
        lmd.append(idx if first is None else lmd[first])
        return idx
    walk(root)
    seen, kr = set(), []
    for i in range(len(labels) - 1, -1, -1):
        if lmd[i] not in seen: seen.add(lmd[i]); kr.append(i)
    kr.sort()
    return labels, lmd, kr

def rename_cost(a, b):
    return 0 if a[0] == b[0] else 1

def ted(t1, t2, ren=rename_cost):
    A, la, ka = _prep(t1); B, lb, kb = _prep(t2)
    n, m = len(A), len(B)
    td = [[0] * m for _ in range(n)]
    for i in ka:
        for j in kb:
            li, lj = la[i], lb[j]
            rows, cols = i - li + 2, j - lj + 2
            fd = [[0] * cols for _ in range(rows)]
            for x in range(1, rows): fd[x][0] = fd[x - 1][0] + 1
            for y in range(1, cols): fd[0][y] = fd[0][y - 1] + 1
            for x in range(1, rows):
                ii = li + x - 1; fx = fd[x]; fp = fd[x - 1]
                for y in range(1, cols):
                    jj = lj + y - 1
                    if la[ii] == li and lb[jj] == lj:
                        v = min(fp[y] + 1, fx[y - 1] + 1, fp[y - 1] + ren(A[ii], B[jj]))
                        fx[y] = v; td[ii][jj] = v
                    else:
                        p, q = la[ii] - li, lb[jj] - lj
                        fx[y] = min(fp[y] + 1, fx[y - 1] + 1, fd[p][q] + td[ii][jj])
    return td[n - 1][m - 1]

def size(t): return 1 + sum(size(c) for c in t[2])

def bushy(n, rnd):  # page -> blocks -> tables -> rows -> cells, ~n nodes
    nodes = [("page", "", [])]; all_ = [nodes[0]]
    types = ["paragraph", "table", "kv", "heading", "row", "cell"]
    while len(all_) < n:
        parent = rnd.choice(all_[: max(1, len(all_) // 2)])
        c = (rnd.choice(types), "", []); parent[2].append(c); all_.append(c)
    return nodes[0]

def chain(n):
    t = ("leaf", "", [])
    for _ in range(n - 1): t = ("node", "", [t])
    return t

def caterpillar(n):  # worst-ish shape for ZS: spine with a leaf at each level
    t = ("leaf", "", [])
    while size(t) < n: t = ("node", "", [("leaf", "", []), t])
    return t

def bench(name, a, b, reps=20):
    ts = []
    for _ in range(reps):
        s = time.perf_counter(); d = ted(a, b); ts.append((time.perf_counter() - s) * 1000)
    ts.sort()
    print(f"{name:28s} n={size(a):4d}/{size(b):4d} ted={d:4d}  p50={ts[len(ts)//2]:8.2f}ms  p99={ts[-1]:8.2f}ms")

if __name__ == "__main__":
    # sanity: identical trees -> 0; one relabel -> 1; one extra leaf -> 1
    t = ("a", "", [("b", "", []), ("c", "", [("d", "", [])])])
    assert ted(t, t) == 0
    assert ted(t, ("a", "", [("b", "", []), ("x", "", [("d", "", [])])])) == 1
    assert ted(t, ("a", "", [("b", "", []), ("c", "", [("d", "", []), ("e", "", [])])])) == 1
    # classic Zhang-Shasha paper example: distance 2
    f = ("f", "", [("d", "", [("a", "", []), ("c", "", [("b", "", [])])]), ("e", "", [])])
    g = ("f", "", [("c", "", [("d", "", [("a", "", []), ("b", "", [])])]), ("e", "", [])])
    assert ted(f, g) == 2, ted(f, g)
    r = random.Random(1)
    bench("bushy 50 vs 50", bushy(50, r), bushy(50, r))
    bench("chain 50 vs 50", chain(50), chain(50))
    bench("caterpillar 50 vs 50", caterpillar(50), caterpillar(50))
    bench("bushy 200 vs 200", bushy(200, r), bushy(200, r), 5)
    bench("bushy 500 vs 500", bushy(500, r), bushy(500, r), 3)
    bench("caterpillar 500 vs 500", caterpillar(500), caterpillar(500), 1)
