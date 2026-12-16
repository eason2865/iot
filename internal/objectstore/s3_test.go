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
	"net/url"
	"os"
	"strings"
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
	s, err := OpenFirmware()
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
	if err = s.Verify(ctx, key, hash, int64(len(data))); err != nil {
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

func TestBucketConfiguration(t *testing.T) {
	t.Setenv("S3_ENDPOINT", "https://objects.example")
	t.Setenv("S3_ACCESS_KEY", "test")
	t.Setenv("S3_SECRET_KEY", "test")
	t.Setenv("S3_REGION", "cn-northwest-1")
	t.Setenv("S3_SESSION_TOKEN", "")
	t.Setenv("S3_ARCHIVE_BUCKET", "test-cn-archive")
	for _, invalid := range []string{"", "aa", "a/b", "a..b", "x?y", "127.0.0.1", "test-cn-archive"} {
		t.Setenv("S3_FIRMWARE_BUCKET", invalid)
		if _, err := OpenFirmware(); err == nil {
			t.Fatalf("accepted firmware bucket %q", invalid)
		}
	}
	t.Setenv("S3_FIRMWARE_BUCKET", "")
	if s, err := OpenArchive(); err != nil || s.bucket != "test-cn-archive" {
		t.Fatalf("archive must work without a firmware bucket: %v", err)
	}
	t.Setenv("S3_FIRMWARE_BUCKET", "test-cn-firmware")
	t.Setenv("S3_ARCHIVE_BUCKET", "")
	s, err := OpenFirmware()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := s.PresignFirmware(t.Context(), "https://upload.example", "t/p/h/v/f.bin", fmt.Sprintf("%x", sha256.Sum256([]byte("x"))), 1)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Path != "/test-cn-firmware/t/p/h/v/f.bin" || !strings.HasSuffix(u.Query().Get("X-Amz-Credential"), "/cn-northwest-1/s3/aws4_request") {
		t.Fatal("incorrect bucket or signing region")
	}
}

func TestAWSIdentitySignsUpload(t *testing.T) {
	for k, v := range map[string]string{"S3_AUTH": "aws", "S3_ACCESS_KEY": "", "S3_SECRET_KEY": "", "S3_SESSION_TOKEN": "", "S3_REGION": "eu-west-1", "S3_ENDPOINT": "https://s3.eu-west-1.amazonaws.com", "S3_FIRMWARE_BUCKET": "iot-test-firmware", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_SESSION_TOKEN": "ephemeral"} {
		t.Setenv(k, v)
	}
	store, err := OpenFirmware()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := store.PresignFirmware(t.Context(), "https://s3.eu-west-1.amazonaws.com", "t/p/h/v/f.bin", strings.Repeat("ab", 32), 16)
	u, _ := url.Parse(raw)
	if err != nil || u.Query().Get("X-Amz-Security-Token") != "ephemeral" {
		t.Fatal("missing AWS session token", err)
	}
	t.Setenv("S3_ACCESS_KEY", "ambiguous")
	if _, err := OpenFirmware(); err == nil {
		t.Fatal("accepted mixed credentials")
	}
}
