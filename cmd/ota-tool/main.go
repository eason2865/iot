// ota-tool signs releases offline and stages verified firmware on Linux terminals.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/encoding/protojson"
	"iot/internal/objectstore"
	"iot/internal/ota"
	pb "iot/proto/core/v1"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(args []string) error {
	if len(args) == 1 && args[0] == "serve-local" {
		if os.Getenv("S3_FIRMWARE_BUCKET") == "firmware" {
			return errors.New("local firmware bucket conflicts with the /firmware/ download route")
		}
		store, err := objectstore.OpenFirmware()
		if err != nil {
			return err
		}
		archive, err := objectstore.OpenArchive()
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err = store.Bootstrap(ctx); err != nil {
			return err
		}
		if err = archive.Bootstrap(ctx); err != nil {
			return err
		}
		srv := http.Server{Addr: ":8080", Handler: store, ReadHeaderTimeout: 5 * time.Second}
		return srv.ListenAndServe()
	}
	if len(args) == 0 {
		return errors.New("usage: ota-tool sign|public-key|stage [options]")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	tenant := fs.String("tenant", "", "tenant ID")
	product := fs.String("product", "", "installed product ID")
	hardware := fs.String("hardware", "", "installed hardware model")
	source := fs.String("from", "", "current running version")
	version := fs.String("to", "", "target version")
	uri := fs.String("url", "", "immutable HTTPS artifact URL")
	input := fs.String("image", "", "firmware file to sign")
	keyFile := fs.String("key", "", "Ed25519 PEM key (private for sign, public otherwise)")
	manifest := fs.String("manifest", "", "signed JSON manifest")
	dir := fs.String("dir", "", "private staging directory")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	raw, err := os.ReadFile(*keyFile)
	if err != nil {
		return err
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return errors.New("invalid PEM key")
	}
	if args[0] == "sign" {
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return err
		}
		key, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return errors.New("Ed25519 signing key required")
		}
		file, err := os.Open(*input)
		if err != nil {
			return err
		}
		defer file.Close()
		hash := sha256.New()
		n, err := io.Copy(hash, file)
		if err != nil {
			return err
		}
		f := &pb.Firmware{Product: *product, Hardware: *hardware, FromVersion: *source, Version: *version, Url: *uri, Size: n, Sha256: hex.EncodeToString(hash.Sum(nil))}
		f.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(key, ota.SigningBytes(*tenant, f)))
		if err = ota.VerifyManifest(*tenant, f, key.Public().(ed25519.PublicKey)); err != nil {
			return err
		}
		b, err := protojson.MarshalOptions{Indent: "  "}.Marshal(f)
		if err == nil {
			_, err = fmt.Println(string(b))
		}
		return err
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return err
	}
	key, ok := parsed.(ed25519.PublicKey)
	if !ok {
		return errors.New("trusted Ed25519 public key required")
	}
	switch args[0] {
	case "public-key":
		_, err = fmt.Println(base64.StdEncoding.EncodeToString(key))
		return err
	case "stage":
		if *dir == "" {
			return errors.New("a staging directory is required")
		}
		data, err := os.ReadFile(*manifest)
		if err != nil {
			return err
		}
		f := new(pb.Firmware)
		if err = protojson.Unmarshal(data, f); err != nil {
			return err
		}
		if err = ota.VerifyManifest(*tenant, f, key); err != nil {
			return err
		}
		if f.Product != *product || f.Hardware != *hardware || f.FromVersion != *source {
			return errors.New("firmware does not match local product, hardware and running version")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
		defer cancel()
		client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		path, err := stage(ctx, client, *dir, f)
		if err == nil {
			_, err = fmt.Println(path)
		}
		return err
	default:
		return errors.New("unknown command")
	}
}
func matches(f *os.File, m *pb.Firmware) (bool, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, m.Size+1))
	return n == m.Size && hex.EncodeToString(h.Sum(nil)) == m.Sha256, err
}
func stage(ctx context.Context, client *http.Client, dir string, m *pb.Firmware) (string, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "stage.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return "", errors.New("another firmware download is running")
	}
	dest := filepath.Join(dir, m.Sha256+".bin")
	if existing, err := os.Open(dest); err == nil {
		ok, e := matches(existing, m)
		existing.Close()
		if e != nil {
			return "", e
		}
		if ok {
			return dest, nil
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	partial := dest + ".part"
	f, err := os.OpenFile(partial, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer f.Close()
	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return "", err
	}
	if offset >= m.Size {
		ok, e := matches(f, m)
		if e != nil {
			return "", e
		}
		if ok {
			if err = f.Sync(); err != nil {
				return "", err
			}
			return dest, os.Rename(partial, dest)
		}
		if err = f.Truncate(0); err != nil {
			return "", err
		}
		offset = 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.Url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept-Encoding", "identity")
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		offset = 0
		if err = f.Truncate(0); err != nil {
			return "", err
		}
	case http.StatusPartialContent:
		if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", offset, m.Size-1, m.Size) {
			return "", errors.New("invalid firmware content range")
		}
	default:
		return "", fmt.Errorf("firmware server returned HTTP %d", resp.StatusCode)
	}
	if _, err = f.Seek(offset, io.SeekStart); err != nil {
		return "", err
	}
	n, err := io.Copy(f, io.LimitReader(resp.Body, m.Size-offset+1))
	if err != nil {
		return "", err
	}
	if n != m.Size-offset {
		return "", errors.New("unexpected length of firmware response")
	}
	ok, err := matches(f, m)
	if err != nil {
		return "", err
	}
	if !ok {
		_ = os.Remove(partial)
		return "", errors.New("firmware SHA-256 mismatch")
	}
	if err = f.Sync(); err != nil {
		return "", err
	}
	if err = os.Rename(partial, dest); err != nil {
		return "", err
	}
	return dest, nil
}
