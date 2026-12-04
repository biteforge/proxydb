# Certificate Generation Guide

This guide shows how to generate certificates for ProxyDB's mTLS setup.

## Prerequisites

Ensure the `certs/` directory exists:

```bash
mkdir -p certs
```

## 1. Generate Certificate Authority (CA)

Generate a self-signed CA certificate that will be used to sign both server and client certificates:

```bash
openssl req -x509 -newkey rsa:4096 \
  -keyout certs/ca.key \
  -out certs/ca.crt \
  -days 365 \
  -nodes \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=ProxyDB-CA"
```

This creates:
- `certs/ca.crt` - CA certificate
- `certs/ca.key` - CA private key

## 2. Generate Server Certificate

### 2.1. Create server certificate signing request (CSR)

```bash
openssl req -newkey rsa:4096 \
  -keyout certs/server.key \
  -out certs/server.csr \
  -nodes \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=localhost"
```

### 2.2. Sign the server certificate with the CA

```bash
openssl x509 -req \
  -in certs/server.csr \
  -CA certs/ca.crt \
  -CAkey certs/ca.key \
  -CAcreateserial \
  -out certs/server.crt \
  -days 365 \
  -extfile <(echo "subjectAltName=DNS:localhost,IP:127.0.0.1")
```

This creates:
- `certs/server.crt` - Server certificate (signed by CA)
- `certs/server.key` - Server private key
- `certs/server.csr` - Server CSR (can be deleted after signing)

## 3. Generate Client Certificate

### 3.1. Create client certificate signing request (CSR)

```bash
openssl req -newkey rsa:4096 \
  -keyout certs/client.key \
  -out certs/client.csr \
  -nodes \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=proxydb-client"
```

### 3.2. Sign the client certificate with the CA

```bash
openssl x509 -req \
  -in certs/client.csr \
  -CA certs/ca.crt \
  -CAkey certs/ca.key \
  -CAcreateserial \
  -out certs/client.crt \
  -days 365
```

This creates:
- `certs/client.crt` - Client certificate (signed by CA)
- `certs/client.key` - Client private key
- `certs/client.csr` - Client CSR (can be deleted after signing)

## 3a. A client certificate with an identity

A client certificate whose first URI SAN names the caller lets proxydb tell
callers apart: `PROXYDB_ADMIN_CLIENTS` lists the ones that may use the admin
methods, and `PROXYDB_LIMITED_CLIENTS` the ones that may write only some
tables (works-storefront docs/plan/web-builder-to-nine.md N7.1):

```bash
openssl req -newkey rsa:2048 -nodes -keyout certs/storefront-client.key \
  -out certs/storefront-client.csr -subj "/CN=works-storefront"
openssl x509 -req -in certs/storefront-client.csr -CA certs/ca.crt -CAkey certs/ca.key \
  -CAcreateserial -out certs/storefront-client.crt -days 365 \
  -extfile <(printf 'subjectAltName=URI:spiffe://worksh.io/works-storefront\nextendedKeyUsage=clientAuth')
```

```bash
# The caller may write these tables and no others; a trailing * is a prefix.
# Several callers: separate with `;`. Reads are never limited. A limited
# caller is also refused DDL/PRAGMA/ATTACH, execute_script and
# provision_tenant. A malformed value stops the server.
PROXYDB_LIMITED_CLIENTS="spiffe://worksh.io/works-storefront=txn_orders,txn_order_items,bld_poll_*"
# report: log "limited client: would refuse" and let it through, to check a
# new list against real traffic. Anything else (or unset) enforces.
PROXYDB_LIMITS_MODE=report
```

works-server's `deployment/issue-storefront-proxydb-cert.sh` issues the
storefront's, and its compose file carries the storefront's list.

## Final Certificate Structure

After following these steps, you should have:

```
certs/
├── ca.crt          # CA certificate (for server's PROXYDB_TLS_CLIENT_CA)
├── ca.key          # CA private key (keep secure)
├── server.crt      # Server certificate (for PROXYDB_TLS_CERT)
├── server.key      # Server private key (for PROXYDB_TLS_KEY)
├── client.crt      # Client certificate (for PROXYDB_TLS_CLIENT_CERT)
└── client.key      # Client private key (for PROXYDB_TLS_CLIENT_KEY)
```

## Server Configuration

Run the server with these environment variables:

```bash
podman volume create proxydb-volume

podman run --rm -d \
  -p 8000:8000 -p 9090:9090 \
  -v proxydb-volume:/app/data \
  -v "$PWD/certs:/app/certs:ro" \
  -e PROXYDB_TLS_CERT=/app/certs/server.crt \
  -e PROXYDB_TLS_KEY=/app/certs/server.key \
  -e PROXYDB_TLS_CLIENT_CA=/app/certs/ca.crt \
  localhost/proxydb-server:latest
```

Use a named volume rather than a `$PWD/data` bind mount — the container runs as an unprivileged uid-999 `app` user, and Podman gives a fresh named volume that same ownership automatically, avoiding the `attempt to write a readonly database` error a host-owned bind mount would cause.

## Client Usage

Test the connection with the sample client:

```bash
PROXYDB_TLS_CLIENT_CERT=certs/client.crt \
PROXYDB_TLS_CLIENT_KEY=certs/client.key \
PROXYDB_TLS_SERVER_CA=certs/ca.crt \
PROXYDB_TLS_SERVER_NAME=localhost \
./target/release/proxydb-client
```

## Security Notes

- Keep `*.key` files secure and never commit them to version control
- The `.gitignore` should already exclude the `certs/` directory
- These certificates are for local development only
- For production, use certificates from a trusted CA
- All certificates generated here are valid for 365 days
