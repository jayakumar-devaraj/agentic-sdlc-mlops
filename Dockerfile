# syntax=docker/dockerfile:1
FROM python:3.12-slim

WORKDIR /app

# git is required only to resolve the agentic-events git dependency below. It is a
# build-only need; nothing in this service shells out to git at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# agentic-events comes from agentic-sdlc-eventbus, whose visibility changes. The
# github_pat BuildKit secret is optional: non-empty -> git uses it, so a private eventbus
# resolves; empty -> anonymous HTTPS, so a public one resolves. It exists only for this
# RUN, and the git config it creates is removed in the same layer, so it never lands in
# the image. Same pattern as agentic-sdlc-control-plane (its ADR-0015).
RUN --mount=type=secret,id=github_pat     sh -c '         if [ -s /run/secrets/github_pat ]; then             git config --global "url.https://x-access-token:$(cat /run/secrets/github_pat)@github.com/.insteadOf" "https://github.com/";         fi &&         pip install --no-cache-dir -r requirements.txt;         status=$?;         rm -f /root/.gitconfig;         exit $status     '

COPY . .

CMD ["python", "-m", "agentic_mlops.main"]
