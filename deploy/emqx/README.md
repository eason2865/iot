# EMQX Kubernetes Deployment

English | [简体中文](README.zh-CN.md)

`cluster.yaml` is the production EMQX long-connection cluster manifest: 3 persistent Core nodes hold cluster state, and 2 stateless Replicant nodes accept device connections. Clients should connect to `emqx-listeners.emqx.svc.cluster.local:1883`; the Operator points that Service at the Replicant nodes.

The default community license of EMQX 5.9 and later supports only a single node. This manifest reads the cluster license from the `emqx-license` Secret on all nodes; do not apply the cluster manifest before creating that Secret.

Install the pinned Operator first. Set `EMQX_LICENSE_KEY` to the cluster license and `IOT_CORE_MQTT_AUTH_TOKEN` to the same callback token used by Core. Create both Secrets before deploying the production manifest.

Both manifests require the `apps.emqx.io/v3beta1` CRD from Operator 3.0. They use structured configuration roots and separate disruption budgets for Core and Replicant pods. Install the CRD before applying either manifest.

```bash
curl -fsSL https://github.com/emqx/emqx-operator/releases/download/3.0.0/install.yaml | kubectl apply --server-side=true -f -
kubectl wait --for=condition=Established crd/emqxes.apps.emqx.io --timeout=2m
kubectl create namespace emqx --dry-run=client -o yaml | kubectl apply -f -
IOT_AUTH_CALLBACK_TOKEN="${IOT_CORE_MQTT_AUTH_TOKEN:?}" python3 scripts/emqx-auth-headers.py | \
  kubectl -n emqx create secret generic iot-runtime-secrets --from-file=EMQX_AUTHN_HEADERS_JSON=/dev/stdin
kubectl -n emqx create secret generic emqx-license --from-literal=key="${EMQX_LICENSE_KEY:?}"
kubectl apply -f deploy/emqx/cluster.yaml
kubectl wait --for=condition=Ready emqx/emqx -n emqx --timeout=10m
```

The production manifest keeps the listener and Dashboard Services private (ClusterIP). Configure the MQTT TLS listener with a certificate for the broker DNS name. Expose only port 8883 through a dedicated TCP load balancer and keep the Dashboard private. The [EMQX license](https://docs.emqx.com/en/emqx/latest/get-started/deploy/license.html) must cover clustered use. The callback URL assumes Core runs in the `iot` namespace. Update that URL if the release moves and set `externalDependencies.emqxNamespace` to the broker namespace.

## Local Mode

Local uses the same Operator, namespace, Service DNS, PVCs, and listener Service, but applies the single-Core-node manifest [`cluster.local.yaml`](cluster.local.yaml). The default community license only permits this mode, so it is used solely to verify connections, shared subscriptions, reconnects, and publish flows — it provides no production HA.

On first install, create the authentication callback Secret and start EMQX before running the application deployment script. The script probes broker connectivity from a Pod. Follow the [local deployment steps](../../docs/local-development.md#start-the-dependencies-and-application) in order.

For a single-node license, schedule core replacement during a maintenance window and keep the existing PVC. A rolling update that briefly starts two cores can fail with `SINGLE_NODE_LICENSE`.

On Docker Desktop, the LoadBalancer Services expose MQTT on port 1883 and the Dashboard on 18083 to the host. The Compose simulator reaches the same broker through its internal forward at `k8s-forward-emqx-listeners:1883`.

Command diagnosis reads the recorded gateway state and sampled MQTT spans through the separate [operations agent](../../docs/production-deployment.md#operations-agent). EMQX continues to handle device authentication, command delivery and ACK forwarding.
