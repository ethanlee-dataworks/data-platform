#!/bin/sh
set -eu
python3 -c 'import os, sys; sys.stdout.write(os.path.expandvars(open("/setup/setup.yaml").read()))' > /tmp/setup.yaml
if grep -v '^ *#' /tmp/setup.yaml | grep -n '\${'; then echo "unset variables in setup.yaml" >&2; exit 1; fi

polaris_cli() {
  polaris --base-url "$POLARIS_URL" --client-id "$POLARIS_ROOT_CLIENT_ID" \
    --client-secret "$POLARIS_ROOT_CLIENT_SECRET" --realm "$POLARIS_REALM" "$@"
}
polaris_cli setup apply /tmp/setup.yaml
polaris_cli principals reset spark --new-client-id "$SPARK_CLIENT_ID" --new-client-secret "$SPARK_CLIENT_SECRET" >/dev/null
echo "spark principal credentials set"
