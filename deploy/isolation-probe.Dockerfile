FROM node:24.12-bookworm-slim
WORKDIR /probe
COPY tests/isolation/probe.mjs /probe/probe.mjs
ENTRYPOINT ["node", "probe.mjs"]
