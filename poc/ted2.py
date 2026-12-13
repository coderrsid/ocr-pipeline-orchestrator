"""Simplified APTED: Zhang-Shasha on the cheaper of left/right path decompositions, plus a cost guard."""
import time
from ted import ted, _prep, size, bushy, chain, caterpillar
import random

def mirror(t): return (t[0], t[1], [mirror(c) for c in reversed(t[2])])

def zs_cost(t):  # number of forest-distance cells ZS fills for this tree = sum of keyroot subtree sizes
    labels, lmd, kr = _prep(t)
    return sum(i - lmd[i] + 1 for i in kr)

class TooExpensive(ValueError): pass

def ted_fast(t1, t2, budget=2e7):
    left = zs_cost(t1) * zs_cost(t2)
    m1, m2 = mirror(t1), mirror(t2)
    right = zs_cost(m1) * zs_cost(m2)   # ordered TED is invariant when both trees are mirrored
    if min(left, right) > budget: raise TooExpensive(f"cost {min(left, right):.0f} > {budget:.0f}")
    return ted(t1, t2) if left <= right else ted(m1, m2)

def zigzag(n):  # defeats both left and right strategies
    t = ("leaf", "", []); flip = False
    while size(t) < n:
        t = ("node", "", [("leaf", "", []), t] if flip else [t, ("leaf", "", [])]); flip = not flip
    return t

def b(name, a, c, reps=5):
    ts = []
    try:
        for _ in range(reps):
            s = time.perf_counter(); d = ted_fast(a, c); ts.append((time.perf_counter() - s) * 1000)
        ts.sort(); print(f"{name:26s} ted={d:4d} p50={ts[len(ts)//2]:8.2f}ms max={ts[-1]:8.2f}ms")
    except TooExpensive as e:
        print(f"{name:26s} rejected ({e})")

if __name__ == "__main__":
    r = random.Random(7)
    for _ in range(200):  # mirrored result must equal plain ZS
        a, c = bushy(30, r), bushy(30, r)
        assert ted(a, c) == ted(mirror(a), mirror(c))
    b("bushy 50", bushy(50, r), bushy(50, r), 20)
    b("caterpillar 50", caterpillar(50), caterpillar(50), 20)
    b("zigzag 50", zigzag(50), zigzag(50), 20)
    b("bushy 500", bushy(500, r), bushy(500, r))
    b("caterpillar 500", caterpillar(500), caterpillar(500))
    b("zigzag 200", zigzag(200), zigzag(200), 1)
    b("zigzag 500", zigzag(500), zigzag(500), 1)
