package deploy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRollbackUsesIndependentDeadlineAndReportsFailure(t *testing.T) {
	forward, cancel := context.WithCancel(t.Context())
	cancel()
	cause := context.DeadlineExceeded
	restoreFailure := errors.New("reload failed")
	called := false
	err := rollbackAfterFailure(forward, cause, func(ctx context.Context) error {
		called = true
		if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
			t.Fatal("rollback inherited canceled deadline")
		}
		return restoreFailure
	})
	if !called || !errors.Is(err, cause) || !errors.Is(err, restoreFailure) {
		t.Fatal(err)
	}
}

func TestAtomicManifestAndLocalCertificate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := write(path, []byte(`{"phase":"old"}`)); err != nil {
		t.Fatal(err)
	}
	if err := write(path, []byte(`{"phase":"new"}`)); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != `{"phase":"new"}` {
		t.Fatal("manifest replacement", err)
	}
	if err = certificate(dir); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || cert.VerifyHostname("localhost") != nil {
		t.Fatal("local certificate", err)
	}
	before, _ := os.ReadFile(filepath.Join(dir, "cert.pem"))
	if err = certificate(dir); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(filepath.Join(dir, "cert.pem"))
	if string(before) != string(after) {
		t.Fatal("existing certificate replaced")
	}
}
