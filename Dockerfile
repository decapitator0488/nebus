# syntax=docker/dockerfile:1

# ---- Stage 1: generate Python protobuf modules -----------------------------
FROM python:3.13-slim AS proto-builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /build

COPY common_model ./common_model
COPY scripts/generate_proto.py ./scripts/generate_proto.py

RUN pip install --no-cache-dir grpcio-tools==1.86.1 \
    && python scripts/generate_proto.py

# ---- Stage 2: runtime image ------------------------------------------------
FROM python:3.13-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN groupadd --system app \
    && useradd --system --gid app --no-create-home --shell /usr/sbin/nologin app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY common_model/pyproject.toml ./common_model/
COPY common_model/common_model ./common_model/common_model
COPY --from=proto-builder \
    /build/common_model/common_model/proto/payments/v1/payments_pb2.py \
    ./common_model/common_model/proto/payments/v1/payments_pb2.py
COPY --from=proto-builder \
    /build/common_model/common_model/proto/payments/v1/payments_pb2.pyi \
    ./common_model/common_model/proto/payments/v1/payments_pb2.pyi

COPY common_tools/pyproject.toml ./common_tools/
COPY common_tools/common_tools ./common_tools/common_tools

COPY payments/pyproject.toml ./payments/
COPY payments/payments ./payments/payments

RUN pip install --no-cache-dir --no-deps ./common_model ./common_tools ./payments

COPY alembic.ini ./
COPY alembic ./alembic
COPY services ./services
COPY scripts ./scripts

RUN chown -R app:app /app
USER app

CMD ["python", "-m", "services.api.main"]
