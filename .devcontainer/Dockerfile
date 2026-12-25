# Everything needed to build and test Estafet, so that the host only needs Docker.
# Used by VS Code ("Reopen in Container").
FROM docker:29-cli AS docker-cli

FROM node:24-trixie-slim AS node

FROM golang:1.27-trixie

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl git jq less make postgresql-client procps rsync \
 && rm -rf /var/lib/apt/lists/*

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins /usr/local/libexec/docker/cli-plugins

RUN go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

WORKDIR /work
CMD ["sleep", "infinity"]
