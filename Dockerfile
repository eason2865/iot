FROM --platform=$BUILDPLATFORM alpine:3.22@sha256:d406446bc05b82480756ce8f1287964d28768c23955fa9480d2a74a2eae7a654 AS trust
RUN apk add --no-cache ca-certificates

FROM scratch

COPY --from=trust /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

ARG TARGETARCH
COPY bin/linux/${TARGETARCH}/ /usr/local/bin/

EXPOSE 8080
