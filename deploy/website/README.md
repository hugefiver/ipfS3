# Serve a DNSLink website

Use this override with the root `docker-compose.yml` to serve one public static site from the same hot Kubo repository that pins your S3 directory versions. Kubo's RPC (`5001`) and HTTP gateway (`8080`) stay on the Compose network. The existing Swarm and S3 port mappings stay unchanged. The website proxy listens on host loopback (`127.0.0.1:8088`); your host's TLS proxy is the public entry point.

## Set up Kubo and the proxy

Use Kubo v0.43.0, Docker Compose 2.24.4 or later (`!override`), and Docker Engine 28 or later for loopback port isolation. Run these POSIX shell commands from the repository root. For an existing deployment, use its current project name (`COMPOSE_PROJECT_NAME` or `-p`), environment file, and S3 configuration so Compose reuses its volumes. For a new one, supply the normal S3 configuration and credentials before starting the services.

Replace `site.example.com` in `nginx.conf` and in the examples below with your lowercase site hostname. Use a dedicated hostname, separate from the S3 API or any other gateway.

```sh
site_compose() { docker compose -f docker-compose.yml -f deploy/website/compose.yml "$@"; }
site_compose config --quiet
site_compose up --wait --no-deps kubo
site_compose exec -T kubo ipfs version
```

With an empty volume, the normal entrypoint initializes the repository. With an existing volume, this applies the private port mappings before enabling DNSLink and reuses the repository and its pins. The proxy expects the existing Kubo HTTP gateway to listen on `kubo:8080` on the Compose network, as configured by the normal entrypoint on first initialization.

Apply the following during a maintenance window with no other Kubo config writers. Create a private backup on the existing volume and record the filename printed by the command:

```sh
site_compose exec -T kubo sh -eu -c '
  umask 077
  backup=$(mktemp "$IPFS_PATH/config.pre-website.XXXXXX")
  cp "$IPFS_PATH/config" "$backup"
  printf "%s\n" "$backup"
'
site_compose exec -e EDITOR=vi kubo ipfs config edit
```

Edit only the following keys in the existing JSON. In `Gateway.PublicGateways`, add the site's hostname as a literal map key (or edit only that hostname's indicated fields if it already exists). If `PublicGateways` is absent or null, create the map. Preserve all other gateway entries, headers, and repository settings.

```json
{
  "Gateway": {
    "NoFetch": true,
    "NoDNSLink": true,
    "PublicGateways": {
      "site.example.com": {
        "NoDNSLink": false,
        "Paths": [],
        "UseSubdomains": false,
        "DeserializedResponses": true
      }
    }
  }
}
```

This is Kubo's [hardened DNSLink configuration](https://github.com/ipfs/kubo/blob/v0.43.0/docs/gateway.md#hardened-dnslink-gateway). The HTTP gateway serves locally available content and stops trying DNSLink for unconfigured hosts. These two defaults are node-wide; if another service requires remote HTTP gateway fetches or implicit DNSLink for other domains, use a separate deployment for this site. The site entry enables ordinary rendered responses without exposing path or subdomain gateways.

```sh
site_compose restart kubo
site_compose up --wait gateway website
site_compose exec -T website nginx -t
```

Point the site's A/AAAA records at your TLS edge. Configure its HTTPS virtual host to send only this hostname to `127.0.0.1:8088`, preserving the bare, lowercase `Host` for Kubo. Reject unmatched hosts at the TLS edge. For example, add this host block to an existing host Nginx installation with the site's certificate:

```nginx
server {
    listen 443 ssl;
    server_name site.example.com;
    ssl_certificate /path/to/fullchain.pem;
    ssl_certificate_key /path/to/privkey.pem;

    if ($http_host != $server_name) { return 421; }

    location / {
        proxy_set_header Host $http_host;
        proxy_cache off;
        proxy_pass http://127.0.0.1:8088;
    }
}
```

The loopback proxy accepts only GET and HEAD and does not expose RPC, direct IPFS/IPNS paths, or arbitrary gateway hosts. It drops query parameters and client headers other than the validated Host and ordinary range controls before contacting Kubo. It replaces upstream caching directives with `Cache-Control: no-store` because the DNSLink name is mutable even though each root CID is immutable. Do not enable caching at the TLS edge or CDN for this hostname.

## Publish and verify a version

Publish only public material. Anyone who obtains a reachable CID can retrieve it outside S3 authorization; changing DNS or releasing the reference does not recall copies already fetched.

1. Upload a static site to a dedicated, hot, unencrypted S3 prefix such as `media/site/`. Include `site/index.html` and its relative assets (for example, `site/assets/site.css`). When updating, remove obsolete keys from the prefix before saving the new snapshot; keeping the previous root version pinned keeps its assets available.
2. Send the following empty-body SigV4 request to the **S3 API**, not to the website proxy. Sign the exact method, bucket path, and query shown. The caller needs `ManageDirectoryRoot` and `ListObjectsV2` on `site/` plus `GetObject` on every current object in that prefix. Follow the [directory root API](../../docs/directory-cid.md#save-or-release-a-directory-root) for representation limits and retention behavior.

   ```http
   POST /media?ipfs3-directory-root=version&prefix=site%2F
   ```

3. Wait for `200` and record the `x-ipfs3-directory-cid` response header. That CID is the confirmed recursively pinned snapshot. Check the release on the hot node before publishing DNS (substitute the returned CID):

   ```sh
   site_compose exec -T kubo ipfs cat /ipfs/ROOT_CID/index.html
   site_compose exec -T kubo ipfs cat /ipfs/ROOT_CID/assets/site.css
   ```

4. In your DNS zone, set one DNSLink TXT value for the site, replacing the previous one on updates:

   ```dns
   _dnslink.site.example.com. 300 IN TXT "dnslink=/ipfs/ROOT_CID"
   ```

5. Verify the TXT answer and the HTTPS responses after DNS and Kubo resolver caches converge:

   ```sh
   dig +short TXT _dnslink.site.example.com
   curl -fsS https://site.example.com/
   curl -fsSI https://site.example.com/assets/site.css
   ```

   Check that the HTML and assets match the published version and that the responses have `Cache-Control: no-store`, not `immutable`. A missing file should return `404`. At the loopback proxy, verify that a Host other than the site yields `421`, a site request to `/ipfs/`, `/ipns/`, or `/api/v0/version` yields `404`, and a site POST to `/` yields `403`. A site GET with `?format=car` and `Accept: application/vnd.ipld.car` should still return normal HTML, without a CAR response or a redirect. From outside the Docker host, verify that neither the loopback website port nor Kubo's RPC or raw gateway port is reachable.

## Roll back or release a version

Keep the previous CID pinned through DNS propagation and for your rollback window. To roll back, replace the TXT value with `dnslink=/ipfs/PREVIOUS_ROOT_CID` and verify the site again after resolver convergence. No S3 object restore is needed. Once a version is no longer referenced by DNS and its rollback window has closed, send an empty-body SigV4 request to release it:

```http
DELETE /media?ipfs3-directory-root=version&prefix=site%2F&versionId=ROOT_CID
```

Release requires `ManageDirectoryRoot` and `ListObjectsV2` on the prefix. A `204` releases the gateway reference, not the S3 objects or other references; on a shared Kubo repository it does not remove the physical pin.

## Remove the website deployment

Remove the public TLS route and DNS records when retiring the site. Stop and remove only the website container, then restore the Kubo settings:

```sh
site_compose stop website
site_compose rm -f website
site_compose exec kubo vi -R /data/ipfs/config.pre-website.XXXXXX
site_compose exec -e EDITOR=vi kubo ipfs config edit
site_compose restart kubo
```

Use your actual backup filename. In the current config, restore `Gateway.NoFetch`, `Gateway.NoDNSLink`, and the site's four edited fields from the backup. Remove keys or the new site entry if they were not present before. If this leaves a newly created `PublicGateways` map empty, restore its prior null or absent state. Leave other domains and unrelated changes intact. Keep the backup private; it contains the repository identity and may contain credentials. This rollback does not replace the config file or remove any volume.

Keep using the override for the private Kubo port mappings. To restore the original Compose mappings as well, run the base file with the same project and environment only after checking that your network policy protects ports `5001` and `8080`; the base file publishes both again:

```sh
docker compose -f docker-compose.yml up --wait --no-deps kubo
```
