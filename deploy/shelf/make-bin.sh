#!/bin/sh
# Статические бинарники сервисов «Полок» для стенда.
set -e
cd "$(dirname "$0")/../.."
mkdir -p deploy/shelf/bin
CGO_ENABLED=0 go build -trimpath -o deploy/shelf/bin/ ./services/shelf/cmd/shelf-command ./services/shelf/cmd/shelf-query
