# `polaris setup apply`, then pin the spark principal's credentials.
FROM python:3.12-slim
RUN pip install --no-cache-dir apache-polaris==1.9.1
COPY setup.yaml apply.sh /setup/
ENTRYPOINT ["/bin/sh", "/setup/apply.sh"]
