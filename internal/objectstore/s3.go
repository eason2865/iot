// Package objectstore provides private path-style S3 storage for telemetry and firmware.
package objectstore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

type Store struct {
	bucket string
	client *s3.Client
	creds  aws.CredentialsProvider
	region string
}

func OpenFirmware() (*Store, error) { return open("S3_FIRMWARE_BUCKET") }
func OpenArchive() (*Store, error)  { return open("S3_ARCHIVE_BUCKET") }

// Each process needs only its own bucket and credentials. Bucket names also
// appear in signed URL paths and the local reverse proxy configuration.
func open(variable string) (*Store, error) {
	bucket := os.Getenv(variable)
	if !bucketName.MatchString(bucket) || strings.Contains(bucket, "..") || net.ParseIP(bucket) != nil {
		return nil, fmt.Errorf("missing or invalid %s", variable)
	}
	if os.Getenv("S3_FIRMWARE_BUCKET") == os.Getenv("S3_ARCHIVE_BUCKET") {
		return nil, errors.New("firmware and telemetry archives require separate buckets")
	}
	endpoint := os.Getenv("S3_ENDPOINT")
	u, err := url.Parse(endpoint)
	creds := aws.Credentials{AccessKeyID: os.Getenv("S3_ACCESS_KEY"), SecretAccessKey: os.Getenv("S3_SECRET_KEY"), SessionToken: os.Getenv("S3_SESSION_TOKEN")}
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || (u.Scheme != "https" && !(u.Scheme == "http" && os.Getenv("S3_ALLOW_HTTP") == "true")) {
		return nil, errors.New("invalid S3 endpoint")
	}
	region := os.Getenv("S3_REGION")
	if region == "" {
		region = "us-east-1"
	}
	var provider aws.CredentialsProvider
	switch os.Getenv("S3_AUTH") {
	case "", "static":
		if !creds.HasKeys() {
			return nil, errors.New("missing S3 credentials")
		}
		provider = credentials.NewStaticCredentialsProvider(creds.AccessKeyID, creds.SecretAccessKey, creds.SessionToken)
	case "aws":
		if creds.AccessKeyID != "" || creds.SecretAccessKey != "" || creds.SessionToken != "" || u.Scheme != "https" || os.Getenv("S3_REGION") == "" {
			return nil, errors.New("S3_AUTH=aws requires HTTPS, explicit S3_REGION and no static S3 keys")
		}
		cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(region))
		if err != nil {
			return nil, err
		}
		provider = cfg.Credentials
	default:
		return nil, errors.New("invalid S3_AUTH")
	}
	client := s3.New(s3.Options{BaseEndpoint: &endpoint, UsePathStyle: true, Region: region, Credentials: provider, RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired})
	return &Store{bucket: bucket, client: client, creds: provider, region: region}, nil
}

// Bootstrap is for the disposable local deployment only.
func (s *Store) Bootstrap(ctx context.Context) error {
	if _, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.bucket}); err == nil {
		return nil
	}
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	return err
}

func (s *Store) PresignFirmware(ctx context.Context, origin, key, hash string, size int64) (string, error) {
	digest, err := hex.DecodeString(hash)
	if err != nil || len(digest) != 32 || size < 1 {
		return "", errors.New("invalid firmware digest or length")
	}
	r, err := http.NewRequestWithContext(ctx, "PUT", origin+"/"+s.bucket+"/"+key+"?X-Amz-Expires=600", nil)
	if err != nil {
		return "", err
	}
	r.ContentLength = size
	r.Header.Set("If-None-Match", "*")
	r.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(digest))
	creds, err := s.creds.Retrieve(ctx)
	if err != nil {
		return "", err
	}
	target, _, err := v4.NewSigner().PresignHTTP(ctx, creds, r, "UNSIGNED-PAYLOAD", "s3", s.region, time.Now(), func(o *v4.SignerOptions) { o.DisableHeaderHoisting = true; o.DisableURIPathEscaping = true })
	return target, err
}

// Check the bytes returned by the storage service, never trust a client-provided ETag.
func (s *Store) Verify(ctx context.Context, key, hash string, size int64) error {
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return err
	}
	defer obj.Body.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(obj.Body, size+1))
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != hash {
		return errors.New("stored object checksum or size mismatch")
	}
	return nil
}

func (s *Store) Archive(ctx context.Context, key string, f io.ReadSeeker, hash string, size int64) error {
	if _, err := f.Seek(0, 0); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: &key, Body: f, ContentLength: &size, IfNoneMatch: aws.String("*"), ContentType: aws.String("application/gzip")})
	var api smithy.APIError
	if err != nil && (!errors.As(err, &api) || api.ErrorCode() != "PreconditionFailed") {
		return err
	}
	return s.Verify(ctx, key, hash, size)
}

func (s *Store) Restore(ctx context.Context, key string, out io.Writer) error {
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return err
	}
	defer obj.Body.Close()
	_, err = io.Copy(out, obj.Body)
	return err
}

var imagePath = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._+-]{0,63}/){4}[a-zA-Z0-9][a-zA-Z0-9._+-]{0,127}\.bin$`)

func ImageKey(origin, tenant, product, hardware, version, raw string) (string, error) {
	key, ok := strings.CutPrefix(raw, origin+"/firmware/")
	if !ok || !imagePath.MatchString(key) || !strings.HasPrefix(key, strings.Join([]string{tenant, product, hardware, version, ""}, "/")) {
		return "", errors.New("firmware URL does not match release")
	}
	return key, nil
}

// ServeHTTP is limited to loopback by local Compose. Production uses an authenticated origin.
func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, ok := strings.CutPrefix(r.URL.Path, "/firmware/")
	if !ok || !imagePath.MatchString(key) || (r.Method != "GET" && r.Method != "HEAD") {
		http.NotFound(w, r)
		return
	}
	in := &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}
	if v := r.Header.Get("Range"); v != "" {
		in.Range = &v
	}
	obj, err := s.client.GetObject(r.Context(), in)
	if err != nil {
		var missing *types.NoSuchKey
		var api smithy.APIError
		switch {
		case errors.As(err, &missing):
			http.NotFound(w, r)
		case errors.As(err, &api) && api.ErrorCode() == "InvalidRange":
			w.WriteHeader(416)
		default:
			http.Error(w, "download unavailable", 502)
		}
		return
	}
	defer obj.Body.Close()
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	if obj.ContentLength != nil {
		w.Header().Set("Content-Length", fmt.Sprint(*obj.ContentLength))
	}
	if obj.ContentRange != nil {
		w.Header().Set("Content-Range", *obj.ContentRange)
		w.WriteHeader(206)
	}
	if r.Method == "GET" {
		_, _ = io.Copy(w, obj.Body)
	}
}
