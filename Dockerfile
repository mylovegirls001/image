FROM node:22-alpine
WORKDIR /opt/afbs
COPY --chown=node:node index.js ./index.js
USER node
ENTRYPOINT ["node", "/opt/afbs/index.js"]
