# Test Deployment Kit (Intel NUC / Linux `amd64`)

Deploy the custom eLabFTW fork (Team Hub, Folders, Relation Graph canvas, and Lab Assistant Chat) on a remote Intel NUC using the prebuilt GitHub Container Registry image (`ghcr.io/rikoimade/elabftw:custom`).

## Versioning & how images are built

The single source of truth for the fork version is the root `VERSION` file using `<upstream>-custom.<revision>` (starting at `6.1.3-custom.1`).

- Inside eLabFTW (footer, Sysconfig, `/api/v2/info`, exports), `src/tools/mkbuildinfo.php` embeds that exact string as `BuildInfo::VERSION` while computing `BuildInfo::VERSION_INT` (`60103`) from the upstream `6.1.3` base.
- Pushing to the `custom` branch (or pushing a git tag like `v6.1.3-custom.1` / `6.1.3-custom.1`) automatically triggers `.github/workflows/build-custom-image.yml`, which builds `containers/deploy-test/Dockerfile` on top of `elabftw/elabimg:edge` (~2–3 minutes) and pushes:
  - `ghcr.io/rikoimade/elabftw:<VERSION>` (e.g., `6.1.3-custom.1` — pinned release tag)
  - `ghcr.io/rikoimade/elabftw:custom` (rolling latest on `custom`)
  - `ghcr.io/rikoimade/elabftw:sha-<short-sha>` (exact commit tag)

To cut a new versioned release:
```bash
echo '6.1.3-custom.2' > VERSION
git add VERSION && git commit -m "chore(release): bump version to 6.1.3-custom.2"
git tag v6.1.3-custom.2
git push origin custom --tags
```

You can also trigger a manual build with a custom version override from the GitHub **Actions** tab (**Build custom test image (GHCR)**).

## 1. First-time setup on the Intel NUC

Prerequisites: Docker Engine + Docker Compose plugin (`docker compose version`), and your Linux user in the `docker` group.

Create a deployment folder on the NUC and grab `docker-compose.yml` + `setup.sh` (either by cloning the repo or copying just this directory):

```bash
mkdir -p ~/elabftw-test && cd ~/elabftw-test
curl -fsSLO https://raw.githubusercontent.com/rikoimade/elabftw/custom/containers/deploy-test/docker-compose.yml
curl -fsSLO https://raw.githubusercontent.com/rikoimade/elabftw/custom/containers/deploy-test/setup.sh
chmod +x setup.sh
```

Run `setup.sh` with the URL users will open (defaults to the NUC's primary IP on port `3148`):

```bash
./setup.sh https://<NUC-IP-OR-HOSTNAME>:3148
```

Start the stack:

```bash
docker compose up -d
docker compose logs -f web
```

On first boot, `AUTO_DB_INIT=true` and `AUTO_DB_UPDATE=true` automatically initialize MySQL and apply all migrations (including the custom `folders` table), and `GENERATE_TLS_CERT=true` creates a self-signed HTTPS certificate.

Open `https://<NUC-IP-OR-HOSTNAME>:3148` in your browser, accept the self-signed certificate warning, and create the initial Sysadmin account.

## 2. Updating the NUC after new commits on `custom`

Wait for the GitHub Actions workflow to finish, then on the NUC:

```bash
cd ~/elabftw-test
docker compose pull
docker compose up -d
```

Database migrations run automatically on startup via `AUTO_DB_UPDATE=true`.

## 3. Alternative: build locally on the NUC (without GHCR)

If you prefer building directly on the NUC from a git clone:

```bash
git clone -b custom https://github.com/rikoimade/elabftw.git
cd elabftw/containers/deploy-test
ELABFTW_IMAGE=elabftw-custom:local docker compose build
ELABFTW_IMAGE=elabftw-custom:local ./setup.sh https://<NUC-IP>:3148
docker compose up -d
```

## 4. Verify Ollama cluster connectivity from the NUC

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

## 5. Switching from self-signed TLS to a reverse proxy

If you later put Caddy, Nginx, or Traefik in front of the NUC:

1. In `.env`, set:
   ```bash
   SITE_URL=https://elab.yourdomain.local
   DISABLE_HTTPS=true
   GENERATE_TLS_CERT=false
   ```
2. Point your reverse proxy to `http://127.0.0.1:3148` and run `docker compose up -d`.
