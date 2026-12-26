# Build with: docker build packages/rangefind-mcp
FROM node:22-slim
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev --ignore-scripts --no-audit --no-fund
COPY bin.js index.js ./
USER node
ENTRYPOINT ["node", "/app/bin.js"]
