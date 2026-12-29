# The demo (`make demo`, docs/testing.md): the web pages with fake data, every
# visitor signed in as a seeded user, admin view included, served over https only.
# Built from the repo root.
# The demo refuses to start when its environment has a deployed control plane's
# settings (`qiita_control_plane.testing.demo.production_markers`); here that is the
# container's environment, which the compose file sets.
FROM ghcr.io/amacneil/dbmate:2.32.0 AS dbmate

FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim
# git: the control plane's lock has a git dependency.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=dbmate /usr/local/bin/dbmate /usr/local/bin/dbmate

WORKDIR /src
COPY qiita-common qiita-common
COPY qiita-control-plane/pyproject.toml qiita-control-plane/uv.lock qiita-control-plane/
COPY qiita-control-plane/src qiita-control-plane/src
COPY qiita-control-plane/db qiita-control-plane/db
COPY docs/web-ui-bibliography.md docs/web-ui-bibliography.md

WORKDIR /src/qiita-control-plane
# With the dev group: `testing.postgres`, which the demo imports, imports pytest.
RUN uv sync --frozen \
    && uv run --no-sync python -m qiita_control_plane.pages.compile_catalogs

# `testing.local_stack.DEMO_CONTAINER_VARIABLE`: the demo runs only where it is "1"
# (`testing.demo.refuse_outside_container`), and the compose file's Postgres service
# counts as local.
ENV QIITA_DEMO_CONTAINER=1 PYTHONUNBUFFERED=1
# The demo runs as an unprivileged user that owns nothing in the image: it only reads
# /src, and writes its scratch directories and its self-signed certificate and key
# under /tmp (`tempfile.mkdtemp`), at each start; the compose file mounts a tmpfs
# there, so neither is in an image layer or the container's own. It starts
# with the venv's own python: `uv run`, even with `--no-sync`, creates a cache
# directory under the home, and this user has none.
RUN useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin demo
USER demo
EXPOSE 8765
ENTRYPOINT ["/src/qiita-control-plane/.venv/bin/python", "-m", "qiita_control_plane.testing.demo", \
            "--bind-address", "0.0.0.0", "--port", "8765"]
