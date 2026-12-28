FROM node:20-bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3-minimal \
      curl \
      ca-certificates \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY package.json index.js ./
COPY public/ ./public/

RUN mkdir -p /app/data /app/public && chown -R node:node /app

ENV NODE_ENV=production
ENV CR_PORT=3000

VOLUME ["/app/data", "/app/public"]

EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD curl -fsS "http://127.0.0.1:${CR_PORT:-3000}/" >/dev/null || exit 1

USER node

CMD ["node", "index.js"]
