package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"iot/internal/ota"
	pb "iot/proto/core/v1"
)

func TestStageSignedFirmwareWithResume(t *testing.T) {
	const content = "signed firmware image"
	var damaged bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if damaged {
			_, _ = w.Write([]byte(strings.Repeat("x", len(content))))
			return
		}
		if r.Header.Get("Range") != "bytes=6-" {
			t.Error("missing resume offset")
		}
		w.Header().Set("Content-Range", "bytes 6-20/21")
		w.WriteHeader(206)
		_, _ = w.Write([]byte(content[6:]))
	}))
	defer server.Close()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	hash := sha256.Sum256([]byte(content))
	f := &pb.Firmware{Product: "energy-storage", Hardware: "BAT-A", FromVersion: "v1", Version: "v2", Size: int64(len(content)), Sha256: hex.EncodeToString(hash[:]), Url: server.URL + "/v2.bin"}
	f.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(priv, ota.SigningBytes("t", f)))
	if err := ota.VerifyManifest("t", f, pub); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, f.Sha256+".bin.part"), []byte(content[:6]), 0600); err != nil {
		t.Fatal(err)
	}
	dest, err := stage(context.Background(), server.Client(), dir, f)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != content {
		t.Fatal("bad staged image")
	}
	damaged = true
	if _, err = stage(context.Background(), server.Client(), t.TempDir(), f); err == nil {
		t.Fatal("tampered bytes accepted")
	}
	f.Product = "connected-vehicle"
	if err = ota.VerifyManifest("t", f, pub); err == nil {
		t.Fatal("unsigned product substitution accepted")
	}
}
