package acceptance

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestDeploymentCallbackHeadersPreserveToken(t *testing.T) {
	for _, token := range []string{`quote"token`, `literal\n\t\u0041`, "tab\tnewline\n中文"} {
		cmd := exec.Command("python3", "../../scripts/emqx-auth-headers.py")
		cmd.Env = append(os.Environ(), "IOT_AUTH_CALLBACK_TOKEN="+token)
		out, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		var headers map[string]string
		if err = json.Unmarshal(out, &headers); err != nil || headers["x_iot_auth_token"] != token || headers["content-type"] != "application/json" {
			t.Fatalf("token changed: headers=%q err=%v", headers, err)
		}
	}
}

func TestDeploymentScriptUsesEncodedHeaders(t *testing.T) {
	dir := t.TempDir()
	kubectl := `#!/usr/bin/env python3
import sys,json,os
if 'current-context' in sys.argv: print('fixture'); sys.exit(0)
assert sys.argv[1:3]==['--context','fixture']
if 'get' in sys.argv and 'crd' in sys.argv: print('v3beta1'); sys.exit(0)
if 'get' in sys.argv and 'emqx-operator-system' in sys.argv: print('ghcr.io/emqx/emqx-operator:3.0.0'); sys.exit(0)
if 'get' in sys.argv and 'emqx' in sys.argv: print('1/0'); sys.exit(0)
if 'wait' in sys.argv or sys.argv[-1].endswith('cluster.local.yaml'):
 with open(os.environ['TOOL_CALLS'], 'a') as log: print(*sys.argv[3:],file=log)
if 'view' in sys.argv: print(os.environ['CLUSTER']); sys.exit(0)
if 'nodes' in sys.argv: print('desktop-control-plane desktop-worker'); sys.exit(0)
for a in sys.argv[1:]:
 if a.startswith('--from-literal=EMQX_AUTHN_HEADERS_JSON='):
  open(os.environ['CAPTURE_HEADERS'],'w').write(a.split('=',2)[2])
if 'apply' in sys.argv: sys.stdin.read()
print('{}')
`
	// Isolate every deployment tool, including kind when it is installed on
	// the host (as on GitHub runners). This test needs no real app image.
	for name, body := range map[string]string{"kubectl": kubectl, "docker": `#!/bin/sh
echo "docker $*" >> "$TOOL_CALLS"
case "$1" in image) echo sha256:abc123 ;; exec) cat >/dev/null ;; esac
`, "helm": `#!/bin/sh
echo "helm $*" >> "$TOOL_CALLS"
`, "kind": `#!/bin/sh
echo "kind $*" >> "$TOOL_CALLS"
`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for cluster, token := range map[string]string{"kind-staging": `quoted"token`, "docker-desktop": `literal\n\u0041`} {
		calls := filepath.Join(dir, cluster+".log")
		capture := filepath.Join(dir, "headers.json")
		args := []string{"../../scripts/helm-deploy-local.sh"}
		if cluster == "kind-staging" {
			args = append(args, "--with-emqx")
		}
		cmd := exec.Command("sh", args...)
		cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "CHECK_EXTERNAL_DEPS=0", "GRPC_TLS_ENABLED=0", "IOT_CORE_MQTT_AUTH_TOKEN="+token, "CAPTURE_HEADERS="+capture, "CLUSTER="+cluster, "TOOL_CALLS="+calls)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("script failed: %v %s", err, out)
		}
		log, err := os.ReadFile(calls)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"helm --kube-context fixture upgrade"}
		if cluster == "kind-staging" {
			want = append(want, "kind load docker-image", "--name staging", "condition=Established crd/emqxes.apps.emqx.io", "condition=Available deployment/emqx-operator-controller-manager", "cluster.local.yaml", "condition=Ready emqx/emqx")
		} else {
			want = append(want, "exec -i desktop-control-plane", "exec -i desktop-worker")
			if strings.Contains(string(log), "kind load") {
				t.Fatal("Docker Desktop image went to kind")
			}
		}
		for _, part := range want {
			if !strings.Contains(string(log), part) {
				t.Fatalf("missing %q in %s", part, log)
			}
		}
		raw, err := os.ReadFile(capture)
		if err != nil {
			t.Fatal(err)
		}
		var headers map[string]string
		if err = json.Unmarshal(raw, &headers); err != nil || headers["x_iot_auth_token"] != token {
			t.Fatalf("script corrupted token: err=%v", err)
		}
	}
}

func TestEMQXOperatorRejectsUnsafeInstall(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"kubectl": `#!/bin/sh
[ "$1" = --context ] && [ "$2" = fixture ] || exit 2
case "$*" in
  *"get crd"*) echo "$STORED" ;;
  *"get deployment"*) echo "$IMAGE" ;;
  *) touch "$MUTATION"; exit 3 ;;
esac`,
		"curl": `#!/bin/sh
while [ "$1" != -o ] && [ "$#" -gt 0 ]; do shift; done
echo corrupted > "$2"`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ stored, image, reason string }{
		{"v2", "", "still stores v2"},
		{"v3beta1", "old-controller", "Existing EMQX controller"},
		{"", "", "checksum mismatch"},
	} {
		marker := filepath.Join(dir, "mutation")
		cmd := exec.Command("sh", "../../scripts/install-emqx-operator.sh")
		cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "IOT_KUBE_CONTEXT=fixture",
			"STORED="+tc.stored, "IMAGE="+tc.image, "MUTATION="+marker)
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), tc.reason) {
			t.Fatalf("want rejection %q, got %v: %s", tc.reason, err, out)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("unexpected mutation for %q", tc.reason)
		}
	}
}
