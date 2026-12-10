FROM node:22-bookworm-slim

# CI-only browser: the job supplies repository dependencies read-only at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends chromium ca-certificates fonts-liberation \
    && rm -rf /var/lib/apt/lists/*

USER node
WORKDIR /workspace
