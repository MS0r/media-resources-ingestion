#!/bin/bash

docker compose -f compose.dev.yml down -v
docker compose -f compose.dev.yml up -d

cargo run -p ingest-server