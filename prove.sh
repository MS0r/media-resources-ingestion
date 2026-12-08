#!/bin/bash

start=cargo run -p ingest-cli -- run config-test.yaml
# run stuff, capture the return code
echo time $(( $(date +%s) - $start ))
