# Build from the repository root: docker build -f packages/rangefind-mcp/Dockerfile .
FROM node:22-slim
WORKDIR /app
COPY package.json package-lock.json ./
COPY packages/rangefind-mcp/package.json ./packages/rangefind-mcp/
RUN npm ci --workspace=rangefind-mcp --omit=dev --ignore-scripts --no-audit --no-fund
COPY packages/rangefind-mcp/bin.js packages/rangefind-mcp/index.js ./packages/rangefind-mcp/
WORKDIR /app/packages/rangefind-mcp
USER node
ENTRYPOINT ["node", "/app/packages/rangefind-mcp/bin.js"]
