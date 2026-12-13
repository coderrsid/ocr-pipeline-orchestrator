Q_LAYOUT_HI = "q:layout:hi"
Q_LAYOUT = "q:layout"
Q_VLM = "q:vlm"
Q_DELAY = "q:delay"
Q_DEAD = "q:dead"
GROUP = "workers"


def job(id): return f"job:{id}"
def page(id, n): return f"page:{id}:{n}"
def seq(id): return f"seq:{id}"
def ev(id): return f"ev:{id}"
def bucket(ep): return f"rl:{ep}"
def idem(key): return f"idem:job:{key}"


RESERVED_PAGES = "ingest:reserved_pages"
RESERVED_BYTES = "ingest:reserved_bytes"
