# Binary is built by scripts/k8s.sh (CGO_ENABLED=0, static). Base reused for its CA certificates.
FROM python:3.13-slim
COPY bin-ingestor-linux /usr/local/bin/ingestor
ENTRYPOINT ["/usr/local/bin/ingestor"]
