# 📜 Contrat d'interface — v1

> Source de vérité partagée par l'API, le worker, la plateforme et la CI.
> À remplir **ensemble** en séquence 0, puis à valider dans l'issue « Contrat d'interface v1 »
> (template `📜 Contrat d'interface`). Toute modification ultérieure passe par une PR relue
> par les rôles concernés.
>
> Validé par : API ☐ · Worker ☐ · Plateforme ☐ · CI & Ops ☐

## Ressources AWS (Floci)

| Élément | Valeur |
|---|---|
| Endpoint (dans le réseau Docker) | `http://floci:4566` |
| Région | `us-east-1` |
| Bucket S3 | `uploads` |
| Queue SQS | `jobs` |
| Dead-letter queue | `jobs-dlq`, `maxReceiveCount=3` (RedrivePolicy posée sur `jobs`) |
| Table DynamoDB | `results`, clé de partition `job_id` (type `S`), mode `PAY_PER_REQUEST` |
| Clé S3 d'un fichier | `<job_id>/<filename>` (`filename` nettoyé par `secure_filename`, `fichier` s'il est vide) |

Les ressources sont créées par `infra/init/init-aws.sh` (rôle Plateforme), qui est **idempotent** : on peut le relancer sans erreur.

## Message SQS (JSON, publié par l'API)

```json
{
  "job_id": "3f1c2a9e-8b7d-4e21-9c0a-5d6e7f8a9b0c",
  "bucket": "uploads",
  "key": "3f1c2a9e-8b7d-4e21-9c0a-5d6e7f8a9b0c/rapport.txt",
  "submitted_at": "2026-12-08T10:15:00.123456+00:00"
}
```

| Champ | Type | Description |
|---|---|---|
| `job_id` | string | UUID v4 généré par l'API (36 caractères) |
| `bucket` | string | bucket S3 où se trouve le fichier |
| `key` | string | clé S3 du fichier |
| `submitted_at` | string | date du dépôt, ISO 8601 en UTC |

## Item DynamoDB (`results`)

| Attribut | Type | Écrit par | Remarque |
|---|---|---|---|
| `job_id` | S | API | clé de partition |
| `status` | S | API puis Worker | valeurs possibles : `PENDING` (API), `DONE` ou `FAILED` (Worker) |
| `filename` | S | API puis Worker | nom du fichier (dernière partie de la clé S3) |
| `submitted_at` | S | API | date du dépôt, ISO 8601 UTC |
| `processed_at` | S | Worker | date du traitement, ISO 8601 UTC |
| `lines` | N | Worker | nombre de lignes (`str.splitlines`) — si `DONE` |
| `words` | N | Worker | nombre de mots (`str.split`) — si `DONE` |
| `bytes` | N | Worker | taille en octets — si `DONE` |
| `sha256` | S | Worker | empreinte SHA-256 hexadécimale du fichier — si `DONE` |
| `error` | S | Worker | message d'erreur — si `FAILED` (contient « introuvable » si le fichier S3 est absent) |

## API HTTP (port 8000)

| Route | Requête | Réponses |
|---|---|---|
| `POST /upload` | `multipart/form-data`, champ `file` (10 Mo max) | `202 {"job_id": "<uuid>"}` · `400 {"error": ...}` si le champ `file` manque · `413` si fichier > 10 Mo |
| `GET /status/<job_id>` | – | `200` + l'item DynamoDB en JSON (nombres en entiers) · `404 {"error": ...}` si job inconnu |
| `GET /healthz` | – | `200 {"status": "ok", "version": "<APP_VERSION>"}` · `503 {"status": "error", ...}` si Floci/bucket injoignable |
| `GET /metrics` | – | `200`, format texte Prometheus |

Ordre imposé dans `POST /upload` : **1.** S3 `put_object` → **2.** DynamoDB `PENDING` → **3.** SQS `send_message` → **4.** réponse `202`.
Ainsi, quand le worker reçoit le message, le fichier et l'item existent déjà.

## Gestion des erreurs du worker

| Cas | Décision |
|---|---|
| Succès | item `DONE` avec les statistiques, `delete_message`, `jobs_processed_total` +1 |
| Fichier S3 absent (`NoSuchKey`) | erreur définitive : item `FAILED` avec `error`, `delete_message` (inutile de réessayer), `jobs_failed_total` +1 |
| Message illisible (JSON invalide, autre exception) | `change_message_visibility(VisibilityTimeout=0)` → nouvel essai immédiat ; après **3 réceptions**, SQS l'envoie dans `jobs-dlq` ; `jobs_failed_total` +1 |

Dans tous les cas, **le worker ne plante jamais** à cause d'un message. Sur `SIGTERM`, il termine
le message en cours puis s'arrête (< 15 s, `stop_grace_period`).

## Métriques Prometheus

| Service | Port | Métriques |
|---|---|---|
| API | `8000` (`/metrics`) | `uploads_total` (Counter) · `http_requests_total{route, code}` (Counter) · `upload_bytes` (Histogram, buckets de 100 o à 10 Mo) |
| Worker | `9100` (`/metrics`) | `jobs_processed_total` (Counter) · `jobs_failed_total` (Counter) · `job_processing_seconds` (Histogram) |

Prometheus scrape les jobs `api` (`api:8000`) et `worker` (`worker:9100`) ; en Swarm, via `tasks.api` et `tasks.worker`.

## Configuration commune

| Variable | Défaut |
|---|---|
| `AWS_ENDPOINT_URL` | `http://floci:4566` |
| `AWS_DEFAULT_REGION` | `us-east-1` |
| `BUCKET_NAME` | `uploads` |
| `QUEUE_NAME` | `jobs` |
| `TABLE_NAME` | `results` |
| `SECRETS_DIR` | `/run/secrets` |
| `APP_VERSION` (API) | `1.0.0` dans l'image, `dev` hors Docker |
| `METRICS_PORT` (Worker) | `9100` |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `test` / `test` — **uniquement en dev** (compose) |

Images `api` et `worker` : utilisateur non-root d'UID **10001**, `HEALTHCHECK` intégré.

**Secrets** : deux Docker secrets, `aws_access_key_id` et `aws_secret_access_key`, créés par
`scripts/swarm-up.sh` et consommés par `api`, `worker` et `init`. Ils sont lus dans
`/run/secrets/<nom>`. S'ils sont absents (mode compose, sans Swarm), les services se rabattent sur
les variables d'environnement `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. Aucun identifiant
n'est écrit dans une image ni dans `stack.yml`.

