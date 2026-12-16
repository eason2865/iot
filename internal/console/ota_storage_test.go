package console

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
	"iot/internal/ota"
	pb "iot/proto/core/v1"
)

type firmwarePublisher struct {
	pb.OTAServiceClient
	calls int
}

func (p *firmwarePublisher) PublishFirmware(context.Context, *pb.PublishFirmwareRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	p.calls++
	return &emptypb.Empty{}, nil
}

func TestFirmwareVerificationWithoutPresignedURLs(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	const key = "t/field-gateway/H1/2.0/gateway.bin"
	const origin = "https://download.example"
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/test-cn-images/"+key ||
			!strings.Contains(r.Header.Get("Authorization"), "/cn-north-1/s3/aws4_request") ||
			r.URL.Query().Has("X-Amz-Signature") {
			t.Error("expected authenticated SDK read from configured firmware bucket")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte("sample"))
	}))
	defer s3.Close()

	keys, _ := json.Marshal(map[string]map[string][]byte{"t": {"field-gateway": pub}})
	t.Setenv("OTA_SIGNING_KEYS", string(keys))
	t.Setenv("OTA_DOWNLOAD_ORIGIN", origin)
	t.Setenv("OTA_UPLOAD_ORIGIN", "")
	t.Setenv("S3_FIRMWARE_BUCKET", "test-cn-images")
	t.Setenv("S3_ARCHIVE_BUCKET", "")
	t.Setenv("S3_REGION", "cn-north-1")
	t.Setenv("S3_ALLOW_HTTP", "true")
	t.Setenv("S3_ENDPOINT", s3.URL)
	t.Setenv("S3_ACCESS_KEY", "test")
	t.Setenv("S3_SECRET_KEY", "test")

	publisher := new(firmwarePublisher)
	g := gateway{mux: http.NewServeMux(), ota: publisher}
	if err := g.configureFirmwareStorage(); err != nil {
		t.Fatal(err)
	}
	g.registerOTA()
	actor := person{account: account{Access: Access{Tenants: map[string]Grant{"t": {Write: true, RegisterDevices: true}}}}}
	ctx := context.WithValue(t.Context(), personKey{}, actor)
	post := func(path, content string, want int) {
		t.Helper()
		f := &pb.Firmware{Product: "field-gateway", Hardware: "H1", FromVersion: "1.0", Version: "2.0",
			Url: origin + "/firmware/" + key, Size: int64(len(content)), Sha256: fmt.Sprintf("%x", sha256.Sum256([]byte(content)))}
		f.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(priv, ota.SigningBytes("t", f)))
		b, err := protojson.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequestWithContext(ctx, "POST", "/console/api/tenants/t/fleet/ota/"+path, strings.NewReader(string(b)))
		w := httptest.NewRecorder()
		g.mux.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: got %d, want %d", path, w.Code, want)
		}
	}
	post("uploads", "sample", http.StatusNotFound)
	post("firmware", "broken", http.StatusUnprocessableEntity)
	post("firmware", "sample", http.StatusNoContent)
	if publisher.calls != 1 {
		t.Fatalf("published %d times", publisher.calls)
	}
}
