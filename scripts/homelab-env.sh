#!/bin/sh
# Print `export KEY='value'` for the homelab Spark Secrets (platform-infra secrets:sync),
# so laptop runs need no .env file. Prints nothing if the cluster is unreachable.
for secret in spark-env spark-reader; do
  kubectl -n compute get secret "$secret" --request-timeout=5s \
    -o go-template='{{range $k, $v := .data}}export {{$k}}='"'"'{{$v | base64decode}}'"'"'{{"\n"}}{{end}}' 2>/dev/null
done
