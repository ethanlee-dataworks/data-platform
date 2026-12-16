#!/bin/sh
# Print `export KEY='value'` for the read-only homelab Secret (platform-infra secrets:sync):
# local runs read homelab tables and landing with it, and never get a key that writes.
# Prints nothing if the cluster is unreachable.
kubectl -n compute get secret spark-reader --request-timeout=5s \
  -o go-template='{{range $k, $v := .data}}export {{$k}}='"'"'{{$v | base64decode}}'"'"'{{"\n"}}{{end}}' 2>/dev/null
