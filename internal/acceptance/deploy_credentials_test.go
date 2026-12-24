package acceptance_test

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

func TestProductionCredentialProjection(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("requires Helm")
	}
	const chart = "../../charts/iot"
	out, err := exec.Command("helm", "template", "test", chart, "-f", chart+"/values-production.yaml").Output()
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string][]string{
		"iot-core":           {"EMQX_INTERNAL_PASSWORD", "IOT_CORE_MQTT_AUTH_TOKEN", "POSTGRES_DSN", "TDENGINE_READ_DSN"},
		"management-api":     {"MANAGEMENT_API_TOKEN", "MANAGEMENT_API_TOKENS", "MANAGEMENT_COMMAND_READ_TOKENS"},
		"telemetry-ingestor": {"EMQX_PASSWORD", "POSTGRES_DSN"},
		"device-worker":      {"EMQX_PASSWORD", "FLEET_WEBHOOK_SECRET", "FLEET_WEBHOOK_TENANT", "FLEET_WEBHOOK_URL", "POSTGRES_DSN", "TDENGINE_DSN"},
	}
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var deployment appsv1.Deployment
		err := dec.Decode(&deployment)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		want, ok := expected[deployment.Name]
		if deployment.Kind != "Deployment" || !ok {
			continue
		}
		delete(expected, deployment.Name)
		pod := deployment.Spec.Template.Spec
		var keys, files []string
		for _, c := range pod.Containers {
			for _, source := range c.EnvFrom {
				if source.SecretRef != nil {
					t.Fatalf("%s imports whole secret", deployment.Name)
				}
			}
			for _, v := range c.Env {
				if v.ValueFrom != nil && v.ValueFrom.SecretKeyRef != nil && v.ValueFrom.SecretKeyRef.Name == "iot-runtime-secrets" {
					keys = append(keys, v.ValueFrom.SecretKeyRef.Key)
				}
			}
		}
		for _, v := range pod.Volumes {
			if v.Secret != nil && v.Secret.SecretName == "iot-grpc-tls" {
				if len(v.Secret.Items) == 0 {
					t.Fatal("unrestricted TLS volume", deployment.Name)
				}
				for _, item := range v.Secret.Items {
					if item.Key != item.Path {
						t.Fatal("wrong TLS path", item)
					}
					files = append(files, item.Key)
				}
			}
		}
		slices.Sort(keys)
		slices.Sort(files)
		if !slices.Equal(keys, want) {
			t.Errorf("%s runtime credentials %v, want %v", deployment.Name, keys, want)
		}
		var certs []string
		switch deployment.Name {
		case "iot-core":
			certs = []string{"ca.crt", "server.crt", "server.key"}
		case "management-api":
			certs = []string{"ca.crt", "client.crt", "client.key"}
		}
		if !slices.Equal(files, certs) {
			t.Errorf("%s TLS files %v, want %v", deployment.Name, files, certs)
		}
	}
	if len(expected) != 0 {
		t.Fatalf("missing deployments: %v", expected)
	}
}
