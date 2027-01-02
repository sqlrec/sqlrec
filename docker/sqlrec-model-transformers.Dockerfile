# syntax=docker/dockerfile:1

FROM python:3.11-slim-bookworm

ENV PYTHONPATH=/app
ENV PYTHONDONTWRITEBYTECODE=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgomp1 libnuma1 \
    && rm -rf /var/lib/apt/lists/*

# Resolve Torch and Accelerate together so pip installs only one CUDA build.
RUN --mount=type=cache,id=sqlrec-pip,target=/root/.cache/pip,sharing=locked \
    pip install --no-compile --timeout 120 --retries 5 \
        --extra-index-url https://download.pytorch.org/whl/cu130 \
        "torch==2.12.1+cu130" \
        "torchvision==0.27.1+cu130" \
        "transformers==4.57.6" \
        "accelerate==1.16.0" \
        huggingface-hub \
        safetensors \
        sentencepiece \
        protobuf \
        fastapi \
        uvicorn \
        pillow \
        httpx

COPY ./sqlrec-model/src/main/python/huggingface/ /app/huggingface/

WORKDIR /app
