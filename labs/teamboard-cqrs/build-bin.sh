#!/bin/sh
# Статические бинарники сервисов для compose.orlova.yaml.
set -e
cd "$(dirname "$0")"
export GOWORK=off CGO_ENABLED=0
mkdir -p bin
(cd command-service && go build -trimpath -o ../bin/command-server ./cmd/server)
(cd query-service && go build -trimpath -o ../bin/query-server ./cmd/server)
