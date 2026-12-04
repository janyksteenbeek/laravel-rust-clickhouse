#!/usr/bin/env bash
# Generates a throwaway certificate authority and a server certificate for `localhost`, for the
# TLS tests. The files go to docker/clickhouse/certs, which git ignores.
set -euo pipefail

certs="$(dirname "$0")/../docker/clickhouse/certs"
# Git ignores the directory, so a fresh clone doesn't have it yet.
mkdir -p "$certs"
cd "$certs"

if [[ -f ca.crt && -f server.crt && -f server.key ]]; then
    echo "certificates already exist in $(pwd)"
    exit 0
fi

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -keyout ca.key -out ca.crt \
    -subj "/CN=laravel-rust-clickhouse test CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null

openssl req -newkey rsa:2048 -nodes \
    -keyout server.key -out server.csr \
    -subj "/CN=localhost" 2>/dev/null

# The certificate names `localhost` only, so connecting by IP address must fail verification.
printf 'subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -days 3650 -out server.crt -extfile server.ext 2>/dev/null

rm -f server.csr server.ext ca.srl
# The server runs as an unprivileged user inside the container and has to read its key.
chmod 644 server.key ca.crt server.crt
chmod 600 ca.key

echo "generated ca.crt, server.crt and server.key in $(pwd)"
