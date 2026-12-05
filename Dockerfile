FROM python:3.12-slim

WORKDIR /app

# Install dependencies first so this layer caches when only source changes.
COPY pyproject.toml .
RUN pip install --no-cache-dir pyyaml sqlite-vec

# Install the omp-fleet package itself (src layout).
COPY src/ src/
RUN pip install --no-cache-dir --no-deps .

# Fleet configuration (override at runtime by mounting your own).
COPY fleet.yaml .

# Live dashboard / colony brain HTTP API.
EXPOSE 9876

CMD ["python3", "-m", "omp_fleet", "--config", "fleet.yaml"]
