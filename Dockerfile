# syntax=docker/dockerfile:1
FROM python:3.12-slim

WORKDIR /app

# git is required only to resolve the agentic-events git dependency below. It is a
# build-only need; nothing in this service shells out to git at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# agentic-events is fetched from agentic-sdlc-eventbus. This build previously mounted a
# PAT as a BuildKit secret; that was removed on the basis that the repository had become
# public. Measured 2026-09-01 it is NOT anonymously readable - git ls-remote with no
# credentials gets `www-authenticate: Basic realm="GitHub"`, while the same command
# against a known-public repository succeeds, so the check is sound and the repository
# is private. This build therefore fails at the step below until that repository is
# public again or a credential is reintroduced here. Nothing in this file is sensitive
# today; restoring the secret mount would be a deliberate change, not a silent one.
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "-m", "agentic_mlops.main"]
