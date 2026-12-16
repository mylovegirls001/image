# ZCP 引导镜像：运行 index.js，由它拉取远程 ufo/app.js 并执行
FROM node:20-alpine

ENV NODE_ENV=production
WORKDIR /app

COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund

COPY index.js ./

EXPOSE 1179
CMD ["node", "index.js"]
