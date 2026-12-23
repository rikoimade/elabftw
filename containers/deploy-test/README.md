# Test Deployment Kit (Server-Side Docker Build)

Deploy the custom eLabFTW fork (Team Hub, Folders, Relation Graph canvas, and Lab Assistant Chat) directly on your server (e.g., Intel NUC / Linux `amd64`) using `docker compose up -d --build`.

## Versioning & how images are built

The single source of truth for the fork version is the root `VERSION` file using `<upstream>-custom.<revision>` (e.g., `6.1.3-custom.1`).

- Inside eLabFTW (footer, Sysconfig, `/api/v2/info`, exports), `src/tools/mkbuildinfo.php` embeds that exact string from `VERSION` as `BuildInfo::VERSION` while computing `BuildInfo::VERSION_INT` (`60103`) from the upstream `6.1.3` base.
- `containers/deploy-test/Dockerfile` layers cleanly on top of `elabftw/elabimg:edge` so local server builds only install Composer/Yarn deps (cached across rebuilds) and compile frontend assets.

To bump the version before updating:
```bash
echo '6.1.3-custom.2' > VERSION
git add VERSION && git commit -m "chore(release): bump version to 6.1.3-custom.2"
git tag v6.1.3-custom.2
git push origin custom --tags
```

## 1. First-time setup on the server

Prerequisites: `git`, Docker Engine, Docker Compose plugin (`docker compose version`), and your Linux user in the `docker` group. Installing the Docker Buildx plugin (`docker buildx version`) is optional but recommended so BuildKit honors `Dockerfile.dockerignore`.

Clone the repository on the server and run `setup.sh`:

```bash
git clone -b custom https://github.com/rikoimade/elabftw.git
cd elabftw/containers/deploy-test
./setup.sh https://<SERVER-IP-OR-HOSTNAME>:3148
```

`setup.sh` creates persistent `data/` folders, builds the local image (`elabftw-custom:local`), and generates `.env` with a valid `SECRET_KEY` and MySQL credentials.

Start the stack:

```bash
docker compose up -d
docker compose logs -f web
```

On first boot, `AUTO_DB_INIT=true` and `AUTO_DB_UPDATE=true` automatically initialize MySQL and apply all migrations (including the custom `folders` table), and `GENERATE_TLS_CERT=true` creates a self-signed HTTPS certificate.

Open `https://<SERVER-IP-OR-HOSTNAME>:3148` in your browser, accept the self-signed certificate warning, and create the initial Sysadmin account.

## 2. Updating the server after new commits

On the server:

```bash
cd /path/to/elabftw
git pull
cd containers/deploy-test
docker compose up -d --build
```

Database migrations run automatically on startup via `AUTO_DB_UPDATE=true`.

> **Migrating an existing server from the old GHCR `.env`**: make sure `ELABFTW_IMAGE=elabftw-custom:local` in `containers/deploy-test/.env` (or remove the `ELABFTW_IMAGE` line so it uses the default), and copy your existing `data/` folder into `elabftw/containers/deploy-test/data/` if you previously ran outside a git clone.

## 3. Verify Ollama cluster connectivity from the server

Once `elabftw-test` is running, verify it can reach the LAN Ollama servers:

```bash
docker exec elabftw-test php -r '
foreach (["one-north" => "172.20.69.81", "two-north" => "172.20.69.69", "three-north" => "172.20.68.250"] as $n => $ip) {
    $ctx = stream_context_create(["http" => ["timeout" => 3]]);
    $r = @file_get_contents("http://$ip:11434/api/tags", false, $ctx);
    echo "$n ($ip): " . ($r ? "OK" : "UNREACHABLE") . "\n";
}
'
```

## 4. Self Vulnerability & Security Scanning

No GitHub Actions or host security tools are required. You can scan the live deployment from three places:

1. **Sysconfig Web UI**: sign in as Sysadmin → **Sysconfig → Security Audit** → click **Run Security Audit** (toggle **Include online CVE lookup** to query Packagist & OSV.dev, and optionally download the JSON report).
2. **CLI inside the container**:
   ```bash
   docker exec elabftw-test bin/console security:audit
   # Offline posture-only scan (air-gapped safe):
   docker exec elabftw-test bin/console security:audit --offline
   # Machine-readable JSON or severity gate:
   docker exec elabftw-test bin/console security:audit --json --fail-on=high
   ```
3. **Pre/post-deploy server script** (git secret hygiene + static check + runtime/CVE audit + optional containerized Trivy OS/layer scan):
   ```bash
   ./scan.sh
   # Include Trivy container image OS & package CVE scan:
   ./scan.sh --image elabftw-custom:local
   ```

## 5. Avoiding Plaintext Passwords & AWS Keys (Docker Secrets & AWS IAM)

Unlike upstream eLabFTW (which requires plaintext `DB_PASSWORD`, `SECRET_KEY`, and `ELAB_AWS_*` in `docker-compose.yml`), this fork supports three passwordless / zero-plaintext options:

### Option A — Docker Secrets (`*_FILE`, works on any host)

All secret variables support a `<VAR>_FILE` companion (`DB_PASSWORD_FILE`, `SECRET_KEY_FILE`, `ELAB_AWS_ACCESS_KEY_FILE`, `ELAB_AWS_SECRET_KEY_FILE`, `ELAB_AWS_SESSION_TOKEN_FILE`, `ELAB_AI_API_KEY_FILE`, `REDIS_PASSWORD_FILE`, `STATUS_PASSWORD_FILE`). PHP reads the mounted file directly from `/run/secrets/` without writing plaintext values into `docker-compose.yml`, `docker inspect`, or `/run/php/elabpool.conf`.

Use the provided [`docker-compose.secrets.yml`](./docker-compose.secrets.yml) overlay:

```bash
mkdir -p secrets && chmod 700 secrets
printf '%s' "<defuse-key>"      > secrets/secret_key
printf '%s' "<db-password>"     > secrets/db_password
printf '%s' "<mysql-root-pass>" > secrets/mysql_root_password
chmod 600 secrets/*

docker compose -f docker-compose.yml -f docker-compose.secrets.yml up -d --build
```

### Option B — AWS S3 via IAM Role (zero static S3 keys)

Leave `ELAB_AWS_ACCESS_KEY` and `ELAB_AWS_SECRET_KEY` **unset** when running on EC2 (Instance Profile / IMDSv2), ECS (Task Role), or EKS (IRSA). `Elabftw\Storage\S3` automatically delegates to the AWS SDK default credential provider chain and uses auto-rotated short-lived credentials.

### Option C — AWS RDS via IAM Database Authentication (zero static RDS password)

For AWS RDS / Aurora MySQL with IAM DB Authentication enabled:

```bash
DB_HOST=mydb.xxxxxxxx.ap-southeast-1.rds.amazonaws.com
DB_PORT=3306
DB_USER=elabftw_iam_user
DB_IAM_AUTH=true
DB_IAM_REGION=ap-southeast-1
DB_CERT_PATH=/etc/ssl/cert.pem
USE_PERSISTENT_MYSQL_CONN=false
# Leave DB_PASSWORD unset
```

eLabFTW signs a 15-minute SigV4 `rds-db` auth token on demand using the attached AWS IAM role.

## 6. Switching from self-signed TLS to a reverse proxy

If you later put Caddy, Nginx, or Traefik in front of the server:

1. In `.env`, set:
   ```bash
   SITE_URL=https://elab.yourdomain.local
   DISABLE_HTTPS=true
   GENERATE_TLS_CERT=false
   ```
2. Point your reverse proxy to `http://127.0.0.1:3148` and run `docker compose up -d`.

## 7. Troubleshooting

### Build failure: `the --chmod option requires BuildKit`

- **Cause:** On Linux servers where Docker Engine is installed without the `buildx` CLI plugin (e.g. Ubuntu packages with `docker-compose` but no `docker-buildx`), `docker build` falls back to the legacy builder. The legacy builder rejects BuildKit-only syntax such as `COPY --chmod=755` and ignores per-Dockerfile `.dockerignore` files (`Dockerfile.dockerignore`), sending the full repository context (~277 MB) instead of only the allowlisted build files.
- **Fix in this repo:** `containers/deploy-test/Dockerfile` uses `COPY` followed by `RUN chmod 755 /usr/sbin/docker-entrypoint.sh` instead of `COPY --chmod=755`, so `./setup.sh` and `docker compose up -d --build` work on both BuildKit and legacy builders.
- **Recommended host setup:** Install `docker-buildx` (e.g. `sudo apt-get install -y docker-buildx` on Ubuntu, or `docker-buildx-plugin` with Docker's official apt repo) to silence the legacy builder deprecation warning and shrink build context uploads via `Dockerfile.dockerignore`.
