# syntax=docker/dockerfile:1.7
FROM python:3.12-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv

# Dependencies are installed from a dedicated requirements file rather than
# `pip install .` so this layer is cached independently of source changes --
# editing app code does not re-resolve or re-download anything.
COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements.txt -r requirements-dev.txt

COPY pyproject.toml ./
COPY db ./db
COPY app ./app
COPY seed ./seed
COPY tests ./tests
COPY bench ./bench

ENV PYTHONPATH=/srv

# Run as a non-root user. Costs nothing, removes a whole class of container
# escape/one-bad-dependency problems.
RUN useradd --system --uid 10001 --create-home svc && chown -R svc:svc /srv
USER svc

EXPOSE 8000

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
