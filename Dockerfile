FROM node:22-alpine

WORKDIR /app

ENV NODE_ENV=production \
    CR_PORT=3000

COPY --chown=node:node package.json ./package.json
COPY --chown=node:node index.js ./
COPY --chown=node:node public ./public

RUN mkdir -p /app/data && chown node:node /app/data

USER node

EXPOSE 3000
VOLUME ["/app/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${CR_PORT}/health" >/dev/null 2>&1 || exit 1

CMD ["node", "index.js"]