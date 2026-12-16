# Upgrading migration-engine

## 2.x to the next release: jobs move to a SQL database

Migration jobs and their logs move out of Redis into a SQL database. SQLite is the default and needs no setup; Postgres is optional (see [DOCKER.md](../DOCKER.md#job-store-sqlite-or-postgres)). Redis keeps only the job queue and the import permits, and Compose now gives it a volume so the queue survives a restart.

### Before you start

1. **Back up your config** (`config.docker.yaml` and `.env`).
2. **Know where your jobs are.** In 2.x the Compose file runs Redis **without a named volume**, so recreating the Redis container loses every job and log. The steps below copy them into the database *before* Redis is recreated. Don't run `docker compose down` or a plain `docker compose up -d` until step 4.
3. **Optional: let running migrations finish.** A job a 2.x worker was running when it stops keeps its state after the upgrade, as it did in 2.x when a worker stopped.

### Upgrade

1. Get the new files (`git pull`, or unpack the release archive). Keep your `config.docker.yaml` and `.env`.
2. Build or load the new image, then recreate **only the api and the worker**, so the 2.x Redis keeps running with your data:

   ```bash
   docker compose build
   docker compose up -d --no-deps api worker
   ```

   On their first start they create the database in the new `migration-data` volume and copy the job hashes and logs from Redis, once. `docker compose logs api` shows `migration-engine: imported N jobs record(s) from Redis`.
3. Check the import:

   ```bash
   docker compose exec api python -m app.db status
   ```

   It lists `Imported from Redis: jobs (N at ...)`. The jobs page shows the same jobs as before.
4. Wait until no job is **PENDING** (the queue lives in Redis, which is recreated now), then recreate Redis with its new volume:

   ```bash
   docker compose up -d
   ```

### Troubleshooting

- **`import from Redis failed ... will be retried at the next start`**: the api or worker couldn't reach Redis. Fix `redis.url`, then restart the api, or run `docker compose exec api python -m app.db import-redis`.
- **`the SQLite database is not on a volume`**: the container runs without the `migration-data` volume (an old Compose file with the new image). The database would be lost when the container is recreated. Use the new `docker-compose.yml`.
- **The old Redis keys are still there.** Expected: the import leaves them in place and the new release no longer reads them.

### Going back to 2.x

2.x reads only Redis. If Redis was not recreated yet, its records are as they were at the upgrade, so everything done since (new jobs, progress, logs) is missing in 2.x. After step 4 Redis no longer holds the 2.x records.
