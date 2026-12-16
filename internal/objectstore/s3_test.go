package objectstore

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestFirmwareScope(t *testing.T) {
	for _, suffix := range []string{"x/p/h/1/f.bin", "t/p/h/2/f.bin", "t/p/h/1/../x.bin", "t/p/h/1/f.bin?q"} {
		if _, err := ImageKey("https://host", "t", "p", "h", "1", "https://host/firmware/"+suffix); err == nil {
			t.Fatal(suffix)
		}
	}
}

func TestLocalS3(t *testing.T) {
	if os.Getenv("IOT_TEST_LOCAL_S3") != "1" {
		t.Skip("requires isolated make ota-local")
	}
	ctx := t.Context()
	s, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile("../../monitoring/ota/local/ca.pem")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("local CA")
	}
	client := http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}, Timeout: 10 * time.Second}
	key := fmt.Sprintf("t/p/h/v%d/f.bin", time.Now().UnixNano())
	data := []byte("test image")
	digest := sha256.Sum256(data)
	hash := fmt.Sprintf("%x", digest)
	addr, err := s.PresignFirmware(ctx, os.Getenv("OTA_UPLOAD_ORIGIN"), key, hash, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		r, _ := http.NewRequest("PUT", addr, bytes.NewReader(data))
		r.Header.Set("If-None-Match", "*")
		r.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(digest[:]))
		res, err := client.Do(r)
		if err != nil {
			t.Fatal("PUT failed")
		}
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if i == 0 && res.StatusCode != 200 || i == 1 && res.StatusCode != 412 {
			t.Fatal(i, res.StatusCode, string(b))
		}
	}
	if err = s.Verify(ctx, Firmware, key, hash, int64(len(data))); err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest("GET", os.Getenv("OTA_DOWNLOAD_ORIGIN")+"/firmware/"+key, nil)
	r.Header.Set("Range", "bytes=2-5")
	res, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	if res.StatusCode != 206 || string(b) != "st i" {
		t.Fatal(res.StatusCode, string(b))
	}
}
