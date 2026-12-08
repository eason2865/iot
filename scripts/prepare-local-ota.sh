#!/bin/sh
# Prepare credentials and a local test CA for the optional Artifactory stack.
set -eu
umask 077
cd "$(dirname "$0")/../monitoring/ota"
mkdir -p local
cd local
if [ ! -e compose.env ]; then
  {
    printf 'JF_DB_PASSWORD=%s\n' "$(openssl rand -hex 24)"
    printf 'JF_ADMIN_PASSWORD=OtA-%s\n' "$(openssl rand -hex 24)"
    printf 'JF_READER_PASSWORD=OtA-%s\n' "$(openssl rand -hex 24)"
    printf 'JF_PUBLISHER_PASSWORD=OtA-%s\n' "$(openssl rand -hex 24)"
  } > compose.env.tmp
  mv compose.env.tmp compose.env
fi
. ./compose.env
reader_auth=$(printf 'ota-reader:%s' "$JF_READER_PASSWORD" | openssl base64 -A)
printf 'proxy_set_header Authorization "Basic %s";\n' "$reader_auth" > reader.conf
if [ ! -e ca.pem ] || ! openssl x509 -checkend 604800 -noout -in ca.pem >/dev/null; then
  openssl req -x509 -newkey rsa:3072 -nodes -days 365 -subj '/CN=Local IoT OTA CA' \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout ca.key -out ca.pem
  # Regenerate the leaf with the new CA on this same invocation.
  rm -f tls.pem
fi
if [ ! -e tls.pem ] || ! openssl x509 -checkend 86400 -noout -in tls.pem >/dev/null; then
  openssl req -new -newkey rsa:2048 -nodes -subj '/CN=localhost' -keyout tls.key -out tls.csr
  printf '%s\n' 'subjectAltName=DNS:localhost,DNS:ota-download,IP:127.0.0.1' \
    'basicConstraints=critical,CA:FALSE' 'extendedKeyUsage=serverAuth' > tls.ext
  openssl x509 -req -in tls.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 90 \
    -extfile tls.ext -out tls.pem
fi
echo 'Local OTA credentials and TLS files are in monitoring/ota/local.'
