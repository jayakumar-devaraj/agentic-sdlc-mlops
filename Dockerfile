# syntax=docker/dockerfile:1
FROM python:3.12-slim

WORKDIR /app

# git is required only to install the private agentic-events dependency below;
# the PAT is mounted as a BuildKit secret and the resulting git config is
# unset within this same layer so it never lands in the built image (same
# pattern as url-shortener-api's Dockerfile).
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN --mount=type=secret,id=github_pat \
    sh -c ' \
        if [ -f /run/secrets/github_pat ]; then \
            git config --global url."https://$(cat /run/secrets/github_pat)@github.com/".insteadOf "https://github.com/"; \
        fi && \
        pip install --no-cache-dir -r requirements.txt && \
        git config --global --unset url."https://$(cat /run/secrets/github_pat 2>/dev/null)@github.com/".insteadOf 2>/dev/null || true \
    '

COPY . .

CMD ["python", "-m", "agentic_mlops.main"]
