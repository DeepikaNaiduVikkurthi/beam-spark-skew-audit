FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src/ ./src/
COPY config/ ./config/
COPY sql/ ./sql/
ENV PYTHONPATH=/app/src
ENTRYPOINT ["python3", "-m", "beam_spark_skew_audit.cli"]
CMD ["audit", "--compare"]
