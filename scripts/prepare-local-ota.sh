#!/bin/sh
# Prepare credentials and a local test CA for the optional S3 stack.
set -eu
umask 077
cd "$(dirname "$0")/../monitoring/ota"
mkdir -p local
cd local
if [ ! -e s3.env ]; then
  {
    printf 'S3_ACCESS_KEY=iot-%s\n' "$(openssl rand -hex 10)"
    printf 'S3_SECRET_KEY=%s\n' "$(openssl rand -hex 32)"
    printf 'S3_FIRMWARE_BUCKET=iot-firmware\nS3_ARCHIVE_BUCKET=iot-telemetry-archive\n'
    printf 'LOCAL_S3_PORT=18333\nLOCAL_OTA_PORT=18443\n'
    printf 'S3_ENDPOINT=http://127.0.0.1:${LOCAL_S3_PORT}\nS3_ALLOW_HTTP=true\n'
    printf 'OTA_UPLOAD_ORIGIN=https://localhost:${LOCAL_OTA_PORT}\nOTA_DOWNLOAD_ORIGIN=https://localhost:${LOCAL_OTA_PORT}\n'
  } > s3.env.tmp
  mv s3.env.tmp s3.env
fi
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
