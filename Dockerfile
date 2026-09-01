# syntax=docker/dockerfile:1
FROM python:3.12-slim

WORKDIR /app

# git is required only to resolve the agentic-events git dependency below. It is a
# build-only need; nothing in this service shells out to git at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# agentic-events resolves over anonymous HTTPS from the public agentic-sdlc-eventbus
# repository, so this build needs no credential and no BuildKit secret mount.
#
# That premise has moved once already: the repository was private on 2026-09-01 and this
# step failed with `could not read Username`. Verified public again the same day - a
# credential-free `git ls-remote` returns tag v0.1.0 at 1b272ee8. So if this step ever
# starts failing on the clone, check that repository's visibility before anything here.
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "-m", "agentic_mlops.main"]
