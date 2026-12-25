#!/bin/sh
# Статические бинарники сервисов и интеграционных проверок для compose.orlova.yaml.
set -e
cd "$(dirname "$0")"
export GOWORK=off CGO_ENABLED=0
go build -trimpath -o bin/ ./cmd/order-command ./cmd/order-query
go test -c -tags=integration -o bin/checks.test ./tests
