# All images of this repository, because the TypeScript packages are built together.
#   docker build --target server .      the Estafet server
#   docker build --target dashboard .   the dashboard
#   docker build --target tiket .       the bus ticket example: workers, shop and services

FROM golang:1.27-alpine AS build-server
WORKDIR /src
COPY go.mod go.sum ./
COPY server server
# Fetches only the modules that the server needs. After a broken connection, the next build goes on where this one stopped.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /estafet ./server/cmd/estafet

FROM scratch AS server
COPY --from=build-server /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build-server /estafet /estafet
USER 65534
EXPOSE 7233
ENTRYPOINT ["/estafet"]

FROM node:24-trixie-slim AS packages
WORKDIR /src
COPY package.json package-lock.json ./
COPY sdk-ts/package.json sdk-ts/
COPY examples/tiket/package.json examples/tiket/
COPY dashboard/package.json dashboard/

FROM packages AS build-sdk
RUN npm ci --no-audit --no-fund
COPY tsconfig.base.json ./
COPY sdk-ts sdk-ts
RUN npm run build --workspace sdk-ts

FROM build-sdk AS build-dashboard
ENV NEXT_TELEMETRY_DISABLED=1
COPY dashboard dashboard
RUN npm run build --workspace dashboard

FROM node:24-trixie-slim AS dashboard
ENV NODE_ENV=production HOSTNAME=0.0.0.0 PORT=3000
WORKDIR /app
COPY --from=build-dashboard /src/dashboard/.next/standalone ./
USER node
EXPOSE 3000
CMD ["node", "dashboard/server.js"]

FROM packages AS tiket-dependencies
RUN npm ci --no-audit --no-fund --omit=dev --workspace examples/tiket

FROM node:24-trixie-slim AS tiket
ENV NODE_ENV=production
RUN mkdir /data && chown node /data
WORKDIR /app/examples/tiket
COPY --from=tiket-dependencies /src/node_modules /app/node_modules
COPY --from=build-sdk /src/sdk-ts/package.json /app/sdk-ts/
COPY --from=build-sdk /src/sdk-ts/dist /app/sdk-ts/dist
COPY examples/tiket/package.json ./
COPY examples/tiket/src src
USER node
CMD ["node", "src/worker.ts"]
