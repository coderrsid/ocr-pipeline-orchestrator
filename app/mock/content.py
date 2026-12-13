"""Pure, deterministic page content seeded by sha1(key). truth_for is the single source; layout/vlm derive from it."""
import hashlib, random

WORDS = "account balance invoice total amount payment due date party agreement clause term notice service tax item quantity price".split()


def page_key(key):
    for st in (":layout", ":vlm"):
        if key.endswith(st):
            return key[: -len(st)]
    return key


def _rng(key):
    key = page_key(key)  # layout and vlm of one page derive from the same truth tree
    return random.Random(int(hashlib.sha1(key.encode()).hexdigest()[:16], 16))


def _sentence(r, n=None):
    return " ".join(r.choice(WORDS) for _ in range(n or r.randint(4, 9)))


def _table(r, y):
    rows, cols = r.randint(2, 4), r.randint(2, 3)
    rh = 24
    kids = [{"type": "row", "bbox": [40, y + i * rh, 520, rh], "children": [
        {"type": "cell", "text": _sentence(r, 2), "bbox": [40 + j * (520 // cols), y + i * rh, 520 // cols, rh], "children": []}
        for j in range(cols)]} for i in range(rows)]
    return {"type": "table", "bbox": [40, y, 520, rows * rh], "children": kids}, rows * rh


def _kv(r, y):
    k, v = r.choice(WORDS).title(), str(r.randint(10, 9999))
    return {"type": "kv", "bbox": [40, y, 520, 22], "children": [
        {"type": "key", "text": k, "bbox": [40, y, 200, 22], "children": []},
        {"type": "value", "text": v, "bbox": [260, y, 300, 22], "children": []}]}, 22


def _para(r, y):
    return {"type": "paragraph", "text": _sentence(r, r.randint(8, 16)), "bbox": [40, y, 520, 40], "children": []}, 40


def _heading(r, y):
    return {"type": "heading", "text": _sentence(r, 3).title(), "bbox": [40, y, 520, 30], "children": []}, 30


def _list(r, y):
    n = r.randint(2, 4)
    return {"type": "list", "bbox": [40, y, 520, n * 20], "children": [
        {"type": "item", "text": _sentence(r, 4), "bbox": [40, y + i * 20, 520, 20], "children": []} for i in range(n)]}, n * 20


TEMPLATES = {  # page types drawn from these block sequences
    "invoice": [_heading, _kv, _kv, _kv, _table, _para],
    "table": [_heading, _table, _table, _para],
    "form": [_heading, _kv, _kv, _kv, _kv, _kv, _list],
    "contract": [_heading, _para, _para, _heading, _para, _list, _para],
}


def truth_for(key: str) -> dict:
    r = _rng(key)
    name = sorted(TEMPLATES)[r.randrange(len(TEMPLATES))]
    y, kids = 40, []
    for fn in TEMPLATES[name]:
        node, h = fn(r, y)
        kids.append(node)
        y += h + 12
    page = {"type": "page", "page": 1, "template": name, "children": kids}
    n = 0
    stack = [page]
    while stack:  # pre-order stable ids
        node = stack.pop()
        node["id"] = f"n{n}"; n += 1
        stack.extend(reversed(node["children"]))
    return page


def _text(node):
    return node.get("text") or " ".join(_text(c) for c in node["children"])


def layout_for(key: str) -> dict:
    return {"blocks": [{"id": n["id"], "type": n["type"], "bbox": n["bbox"], "reading_order": i}
                       for i, n in enumerate(truth_for(key)["children"])]}


def vlm_for(key: str) -> dict:
    out = []
    for n in truth_for(key)["children"]:
        b = {"id": n["id"], "type": n["type"], "text": _text(n)}
        if n["type"] == "table":
            rows = [[_text(c) for c in row["children"]] for row in n["children"]]
            b["table_md"] = "\n".join(["| " + " | ".join(rows[0]) + " |", "|" + "---|" * len(rows[0])]
                                      + ["| " + " | ".join(x) + " |" for x in rows[1:]])
        elif n["type"] == "kv":
            b["kv"] = [[n["children"][0]["text"], n["children"][1]["text"]]]
        out.append(b)
    return {"blocks": out}
