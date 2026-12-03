FROM node:22-bookworm-slim AS build

WORKDIR /workspace
COPY iceberg-typescript/ ./iceberg-typescript/
COPY iceberg-sql/ ./iceberg-sql/
COPY iceberg-catalog/ ./iceberg-catalog/

WORKDIR /workspace/iceberg-typescript
RUN npm ci && npm run build

WORKDIR /workspace/iceberg-sql
RUN npm ci && npm run build

WORKDIR /workspace/iceberg-catalog
RUN npm ci && npm run build

FROM node:22-bookworm-slim AS runtime

ENV NODE_ENV=production
WORKDIR /app

COPY iceberg-catalog/docker/package.json ./package.json
COPY iceberg-catalog/docker/package-lock.json ./package-lock.json
RUN npm ci --omit=dev

COPY --from=build /workspace/iceberg-catalog/dist ./dist
COPY --from=build /workspace/iceberg-typescript/package.json \
  ./node_modules/iceberg-typescript/package.json
COPY --from=build /workspace/iceberg-typescript/dist \
  ./node_modules/iceberg-typescript/dist
COPY --from=build /workspace/iceberg-sql/package.json \
  ./node_modules/iceberg-sql/package.json
COPY --from=build /workspace/iceberg-sql/dist \
  ./node_modules/iceberg-sql/dist

RUN chown -R node:node /app

EXPOSE 8181 9090
USER node
CMD ["node", "dist/cli.js"]
