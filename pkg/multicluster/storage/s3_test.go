package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 implements just enough of the path-style S3 protocol (PutObject,
// GetObject, HeadObject, HeadBucket) to exercise S3Store without external
// services or test dependencies. Unknown keys return a NoSuchKey XML error.
type fakeS3 struct {
	mu      sync.RWMutex
	objects map[string][]byte
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) == 1 && parts[0] == "test-bucket" {
		// HeadBucket.
		w.WriteHeader(http.StatusOK)
		return
	}
	if len(parts) < 2 || parts[0] != "test-bucket" || parts[1] == "" {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	key := parts[1]
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") || r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
			data, err = decodeAWSChunked(data)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		f.mu.Lock()
		if _, ok := f.objects[key]; ok && r.Header.Get("If-None-Match") == "*" {
			f.mu.Unlock()
			writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		f.objects[key] = data
		f.mu.Unlock()
		w.Header().Set("ETag", `"fake-etag"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		f.mu.Lock()
		delete(f.objects, key)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case http.MethodHead, http.MethodGet:
		f.mu.RLock()
		data, ok := f.objects[key]
		f.mu.RUnlock()
		if !ok {
			writeS3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("ETag", `"fake-etag"`)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	default:
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed")
	}
}

func writeS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message><Resource>/test-bucket</Resource><RequestId>1</RequestId></Error>`, code, code)
}

// decodeAWSChunked decodes the aws-chunked streaming payload format used by
// minio-go for signed PutObject requests:
//
//	<hex-size>;chunk-signature=...\r\n<data>\r\n ... 0;chunk-signature=...\r\n\r\n
func decodeAWSChunked(raw []byte) ([]byte, error) {
	var out []byte
	for len(raw) > 0 {
		lineEnd := bytes.Index(raw, []byte("\r\n"))
		if lineEnd < 0 {
			return nil, fmt.Errorf("invalid aws-chunked payload: missing chunk header")
		}
		header := string(raw[:lineEnd])
		sizeHex, _, _ := strings.Cut(header, ";")
		var size int64
		if _, err := fmt.Sscanf(sizeHex, "%x", &size); err != nil {
			return nil, fmt.Errorf("invalid aws-chunked chunk size %q: %w", sizeHex, err)
		}
		raw = raw[lineEnd+2:]
		if size == 0 {
			break
		}
		if int64(len(raw)) < size+2 {
			return nil, fmt.Errorf("invalid aws-chunked payload: short chunk")
		}
		out = append(out, raw[:size]...)
		raw = raw[size+2:]
	}
	return out, nil
}

func TestS3StoreWithFakeS3(t *testing.T) {
	srv := httptest.NewServer(newFakeS3())
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	store, err := NewS3Store(S3Config{
		Endpoint:       u.Host,
		Region:         "us-east-1",
		Bucket:         "test-bucket",
		AccessKey:      "test-ak",
		SecretKey:      "test-sk",
		UseSSL:         false,
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}

	ctx := context.Background()
	key := "velero/clusters/prod-a/backups/b1/b1.tar.gz"
	data := []byte("backup archive content")
	if err := store.Put(ctx, key, bytes.NewReader(data), int64(len(data)), "application/gzip"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	size, err := store.Stat(ctx, key)
	if err != nil || size != int64(len(data)) {
		t.Fatalf("Stat = %d, %v; want %d", size, err, len(data))
	}
	rc, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get content = %q, %v", got, err)
	}

	marker := "runs/item/backups/name/velero-backup.json"
	if err := store.Create(ctx, marker, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := store.Create(ctx, marker, []byte("second")); err == nil {
		t.Fatal("conditional create overwrote a committed marker")
	}
	if err := store.Delete(ctx, marker); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Stat(ctx, marker); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("marker survived deletion: %v", err)
	}
	if _, err := store.Get(ctx, "missing/key"); !errors.Is(err, ErrObjectNotFound) {
		t.Errorf("Get missing key error = %v, want ErrObjectNotFound", err)
	}
	if _, err := store.Stat(ctx, "missing/key"); !errors.Is(err, ErrObjectNotFound) {
		t.Errorf("Stat missing key error = %v, want ErrObjectNotFound", err)
	}
}
