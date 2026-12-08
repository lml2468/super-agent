FROM node:24.12-bookworm-slim
WORKDIR /app
LABEL org.opencontainers.image.source="https://github.com/lml2468/super-agent" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN --mount=type=secret,id=registry_ca \
    if [ -s /run/secrets/registry_ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/registry_ca; fi; \
    npm install --global --ignore-scripts --fetch-retries=1 pnpm@11.25.0
COPY --chown=node:node package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY --chown=node:node apps/dsh-host/package.json ./apps/dsh-host/package.json
RUN --mount=type=secret,id=registry_ca \
    if [ -s /run/secrets/registry_ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/registry_ca; fi; \
    pnpm install --prod --frozen-lockfile

COPY --chown=node:node apps ./apps
COPY --chown=node:node packages ./packages
COPY --chown=node:node LICENSE ./
USER node
ENV SUPER_AGENT_BIND_HOST=0.0.0.0
EXPOSE 3000
CMD ["node", "apps/control/src/main.ts"]
