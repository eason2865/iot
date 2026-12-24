# Alpine ships the CA bundle used by the static binaries.
FROM --platform=$BUILDPLATFORM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS trust

FROM scratch

COPY --from=trust /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

ARG TARGETARCH
COPY bin/linux/${TARGETARCH}/ /usr/local/bin/

EXPOSE 8080
