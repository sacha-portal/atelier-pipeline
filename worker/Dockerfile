# syntax=docker/dockerfile:1

# --- Stage 1 : Builder ---
FROM python:3.12.16-trixie AS builder

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# --- Stage 2 : Runtime ---
FROM python:3.12.16-slim-trixie

# Création d'un groupe et d'un utilisateur non-root avec l'UID fixe 10001
RUN groupadd --gid 10001 worker && \
    useradd --uid 10001 --gid 10001 --shell /usr/sbin/nologin --create-home worker

WORKDIR /app

# Copie de l'environnement virtuel compilé depuis le stage builder
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

# Copie du script applicatif avec les bons droits
COPY --chown=10001:10001 worker.py .

USER 10001:10001

# Vérification de santé via Python (évite d'installer curl/wget dans l'image slim)
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9100/metrics')" || exit 1

CMD ["python", "worker.py"]