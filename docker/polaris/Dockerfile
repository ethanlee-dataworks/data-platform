# Runs `polaris setup apply` with the official Polaris CLI, then pins the spark principal's
# credentials to the values in the environment so local config can carry fixed dev values.
FROM python:3.12-slim
RUN pip install --no-cache-dir apache-polaris==1.9.1
COPY setup.yaml apply.sh /setup/
ENTRYPOINT ["/bin/sh", "/setup/apply.sh"]
