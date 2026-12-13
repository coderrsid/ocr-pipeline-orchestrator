FROM python:3.12-slim
WORKDIR /srv
COPY pyproject.toml /srv/
# deps only (pinned in pyproject); code is copied after so edits don't bust the layer
RUN python - <<'PY' > /tmp/req.txt
import tomllib
p = tomllib.load(open("pyproject.toml", "rb"))["project"]
print("\n".join(p["dependencies"] + p["optional-dependencies"]["dev"]))
PY
RUN pip install --no-cache-dir -r /tmp/req.txt
COPY app /srv/app
COPY tests /srv/tests
COPY bench /srv/bench
ENV PYTHONPATH=/srv PYTHONUNBUFFERED=1
