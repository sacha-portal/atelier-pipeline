"""Worker du pipeline : consomme la queue SQS, analyse le fichier S3, écrit le résultat dans DynamoDB.

Contrat : voir docs/CONTRAT.md (source de vérité partagée avec l'API).
"""

import hashlib
import json
import logging
import os
import signal
import time
from datetime import UTC, datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from prometheus_client import Counter, Histogram, start_http_server

BUCKET_NAME = os.environ.get("BUCKET_NAME", "uploads")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "jobs")
TABLE_NAME = os.environ.get("TABLE_NAME", "results")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "9100"))
SECRETS_DIR = os.environ.get("SECRETS_DIR", "/run/secrets")

logging.basicConfig(level=logging.INFO, format="%(asctime)s worker %(levelname)s %(message)s")
log = logging.getLogger("worker")

JOBS_PROCESSED = Counter("jobs_processed_total", "Nombre total de jobs traités avec succès")
JOBS_FAILED = Counter("jobs_failed_total", "Nombre total de jobs en échec")
PROCESSING_SECONDS = Histogram("job_processing_seconds", "Temps de traitement d'un job en secondes")


class PermanentError(Exception):
    """Erreur définitive (fichier absent...) : inutile de réessayer le message."""


running = True


def stop(signum, _frame):
    """SIGTERM (docker stop, rolling update) : on finit le message en cours puis on sort."""
    global running
    log.info("signal %s reçu, arrêt après le message en cours", signum)
    running = False


def read_secret(name, env_var):
    """Lit un Docker secret (/run/secrets/<name>), sinon la variable d'environnement."""
    try:
        with open(os.path.join(SECRETS_DIR, name), encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return os.environ.get(env_var)


def aws(service, kind="client"):
    """Crée un client (ou une ressource) boto3 pointant vers Floci."""
    factory = boto3.client if kind == "client" else boto3.resource
    return factory(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=read_secret("aws_access_key_id", "AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=read_secret("aws_secret_access_key", "AWS_SECRET_ACCESS_KEY"),
        config=Config(connect_timeout=2, read_timeout=15, retries={"max_attempts": 2}),
    )


def compute_stats(data):
    """Calcule les statistiques du contrat pour le contenu `data` (bytes)."""
    text = data.decode("utf-8", errors="replace")
    return {
        "lines": len(text.splitlines()),
        "words": len(text.split()),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def process(body, s3, table):
    """Traite un message SQS. Lève PermanentError si le job ne pourra jamais réussir."""
    payload = json.loads(body)

    # Récupération des champs du contrat (avec valeurs de repli courantes)
    job_id = payload.get("job_id") or payload.get("id")
    bucket = payload.get("bucket", BUCKET_NAME)
    key = payload["key"]
    filename = payload.get("filename") or os.path.basename(key)

    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        data = response["Body"].read()
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in ("NoSuchKey", "404", "NotFound"):
            raise PermanentError(f"Fichier introuvable dans S3 : {bucket}/{key}") from exc
        raise

    stats = compute_stats(data)
    processed_at = datetime.now(UTC).isoformat()

    item = {
        "job_id": job_id,
        "status": "DONE",
        "filename": filename,
        "processed_at": processed_at,
        **stats,
    }
    if payload.get("submitted_at"):
        item["submitted_at"] = payload["submitted_at"]
    table.put_item(Item=item)
    log.info("job %s traité avec succès (%s)", job_id, filename)


def handle(message, sqs, queue_url, s3, table):
    """Traite un message et décide de son sort : supprimé, FAILED, ou retenté (→ DLQ)."""
    receipt = message["ReceiptHandle"]
    body = message.get("Body", "")

    start_time = time.perf_counter()
    try:
        process(body, s3, table)
        PROCESSING_SECONDS.observe(time.perf_counter() - start_time)
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)
        JOBS_PROCESSED.inc()

    except PermanentError as exc:
        PROCESSING_SECONDS.observe(time.perf_counter() - start_time)
        log.error("erreur permanente sur le message : %s", exc)
        try:
            payload = json.loads(body)
            job_id = payload.get("job_id") or payload.get("id")
            if job_id:
                table.put_item(
                    Item={
                        "job_id": job_id,
                        "status": "FAILED",
                        "filename": os.path.basename(payload.get("key", "")),
                        "submitted_at": payload.get("submitted_at", ""),
                        "error": str(exc),
                        "processed_at": datetime.now(UTC).isoformat(),
                    }
                )
        except Exception as db_exc:  # noqa: BLE001
            log.error("impossible d'écrire le statut FAILED dans DynamoDB : %s", db_exc)

        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)
        JOBS_FAILED.inc()

    except Exception as exc:  # noqa: BLE001
        PROCESSING_SECONDS.observe(time.perf_counter() - start_time)
        log.warning("erreur temporaire lors du traitement (%s), remise en file immédiate", exc)
        try:
            sqs.change_message_visibility(
                QueueUrl=queue_url,
                ReceiptHandle=receipt,
                VisibilityTimeout=0,
            )
        except Exception as sqs_exc:  # noqa: BLE001
            log.error("échec du reset de visibilité SQS : %s", sqs_exc)
        JOBS_FAILED.inc()


def get_queue_url(sqs):
    """Attend que la queue existe (l'init infra peut être en retard au démarrage)."""
    while running:
        try:
            return sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
        except Exception as exc:  # noqa: BLE001
            log.warning("queue %s indisponible (%s), nouvel essai dans 2 s", QUEUE_NAME, exc)
            time.sleep(2)
    return None


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    start_http_server(METRICS_PORT)
    sqs, s3 = aws("sqs"), aws("s3")
    table = aws("dynamodb", "resource").Table(TABLE_NAME)
    queue_url = get_queue_url(sqs)
    if not queue_url:
        return

    log.info("en écoute sur %s, métriques sur :%d", queue_url, METRICS_PORT)
    while running:
        try:
            resp = sqs.receive_message(
                QueueUrl=queue_url,
                WaitTimeSeconds=10,
                MaxNumberOfMessages=5,
            )
            for message in resp.get("Messages", []):
                if not running:
                    break
                handle(message, sqs, queue_url, s3, table)
        except Exception as exc:  # noqa: BLE001
            log.error("erreur lors du polling SQS : %s", exc)
            time.sleep(2)

    log.info("arrêt propre")


if __name__ == "__main__":
    main()
