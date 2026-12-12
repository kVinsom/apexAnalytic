// Package deploy performs reviewable local blue-green routing with durable manifests.
package deploy

import (
	"apexanalytic/internal/event"
	"apexanalytic/internal/probe"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type State struct {
	SourceDigest                                               string
	Current, Previous, CurrentImage, PreviousImage, ConfigHash string
	Schema                                                     int
	At                                                         time.Time
}

func SourceDigest() (string, error) {
	var names []string
	for _, root := range []string{"cmd", "internal", "integration", "pkg", "schemas", "deploy", "scripts", "examples", "fixtures", ".github"} {
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				names = append(names, path)
			}
			return nil
		})
		if err != nil {
			return "", err
		}
	}
	names = append(names, "go.mod", "go.sum", "compose.yaml", "compose.ha.yaml", "compose.staging.yaml")
	sort.Strings(names)
	h := sha256.New()
	for _, name := range names {
		_, _ = io.WriteString(h, filepath.ToSlash(name)+"\x00")
		f, err := os.Open(name)
		if err != nil {
			return "", err
		}
		_, err = io.Copy(h, f)
		_ = f.Close()
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type Options struct {
	Image, ES, Token, Site string
	Rollback               bool
}

func rollbackAfterFailure(ctx context.Context, failure error, restore func(context.Context) error) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
	defer cancel()
	if err := restore(cleanup); err != nil {
		return errors.Join(failure, fmt.Errorf("rollback unverified: %w", err))
	}
	return failure
}

func verifyRoute(ctx context.Context, client *http.Client, o Options, slot string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := probe.SendInstance(ctx, client, "https://localhost:8443", o.Token, slot, probe.Event(o.Site, "deploy"))
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("route to %s unverified: %w", slot, err)
		case <-ticker.C:
		}
	}
}

func docker(ctx context.Context, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), env...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker operation failed: %w: %s", err, b)
	}
	return strings.TrimSpace(string(b)), nil
}
func write(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(tmp, path)
}
func certificate(dir string) error {
	return EnsureLocalCertificate(dir)
}

// EnsureLocalCertificate creates a short-lived local trust root and ingress
// certificate with localhost and any fixture-only DNS names.
func EnsureLocalCertificate(dir string, hosts ...string) error {
	if _, err := os.Stat(filepath.Join(dir, "cert.pem")); err == nil {
		return nil
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return err
	}
	cert := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "apexAnalytic local test ingress"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(30 * 24 * time.Hour), DNSNames: append([]string{"localhost"}, hosts...), IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		return err
	}
	priv, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err = write(filepath.Join(dir, "key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv})); err != nil {
		return err
	}
	return write(filepath.Join(dir, "cert.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}
func Rollout(ctx context.Context, o Options) (State, error) {
	var state State
	if o.Token == "" || o.Site == "" || o.ES == "" {
		return state, errors.New("explicit canary credential, site and ES required")
	}
	dir := filepath.Join(".cache", "rollout")
	runtimeDir := filepath.Join(dir, "runtime")
	if err := os.MkdirAll(runtimeDir, 0700); err != nil {
		return state, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "deploy.lock"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return state, fmt.Errorf("deployment already locked: %w", err)
	}
	_ = lock.Close()
	defer os.Remove(filepath.Join(dir, "deploy.lock"))
	statePath := filepath.Join(dir, "state.json")
	if b, err := os.ReadFile(statePath); err == nil {
		if err = json.Unmarshal(b, &state); err != nil {
			return state, err
		}
	} else if !os.IsNotExist(err) {
		return state, err
	}
	target := "blue"
	if state.Current == "blue" {
		target = "green"
	}
	image := o.Image
	if o.Rollback {
		if state.Previous == "" {
			return state, errors.New("no previous deployment")
		}
		target = state.Previous
		image = state.PreviousImage
	}
	if target != "blue" && target != "green" {
		return state, errors.New("invalid target slot")
	}
	resolved, err := docker(ctx, nil, "image", "inspect", "--format", "{{.Id}}", image)
	if err != nil {
		return state, err
	}
	if !strings.HasPrefix(resolved, "sha256:") {
		return state, errors.New("image has no immutable content ID")
	}
	if err = certificate(runtimeDir); err != nil {
		return state, err
	}
	blue, green := resolved, resolved
	if state.Current == "blue" {
		blue = state.CurrentImage
	} else if state.Current == "green" {
		green = state.CurrentImage
	}
	if target == "blue" {
		blue = resolved
	} else {
		green = resolved
	}
	env := []string{"BLUE_IMAGE=" + blue, "GREEN_IMAGE=" + green}
	compose := func(ctx context.Context, args ...string) error {
		_, err := docker(ctx, env, append([]string{"compose", "-f", "compose.yaml", "-f", "deploy/compose.bluegreen.yaml"}, args...)...)
		return err
	}
	if err = compose(ctx, "up", "-d", "--no-deps", "receiver-"+target); err != nil {
		return state, err
	}
	candidate := "http://localhost:8081"
	if target == "green" {
		candidate = "http://localhost:8082"
	}
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	ready := false
	for time.Now().Before(deadline) && ctx.Err() == nil {
		window, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = probe.Send(window, client, candidate, o.Token, []event.Event{probe.Event(o.Site, "deploy")})
		cancel()
		if err == nil {
			ready = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !ready {
		return state, errors.New("candidate not ready; existing routing retained")
	}
	window, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = probe.Canary(window, client, candidate, o.ES, o.Token, os.Getenv("ES_API_KEY"), o.Site)
	cancel()
	if err != nil {
		return state, fmt.Errorf("candidate canary: %w", err)
	}
	upstream := filepath.Join(runtimeDir, "upstream.conf")
	previous, err := os.ReadFile(upstream)
	if err != nil && (!os.IsNotExist(err) || state.Current != "") {
		return state, fmt.Errorf("read previous route: %w", err)
	}
	cert, err := os.ReadFile(filepath.Join(runtimeDir, "cert.pem"))
	if err != nil {
		return state, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(cert) {
		return state, errors.New("invalid proxy certificate")
	}
	secure := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}}
	defer secure.CloseIdleConnections()
	if err = write(upstream, []byte("server receiver-"+target+":8080;\n")); err != nil {
		return state, err
	}
	restore := func(cleanup context.Context) error {
		if len(previous) == 0 {
			return errors.Join(compose(cleanup, "stop", "proxy"), os.Remove(upstream))
		}
		if err := write(upstream, previous); err != nil {
			return err
		}
		if err := compose(cleanup, "exec", "-T", "proxy", "nginx", "-s", "reload"); err != nil {
			return err
		}
		if state.Current != "" {
			return verifyRoute(cleanup, secure, o, state.Current)
		}
		return nil
	}
	if err = compose(ctx, "up", "-d", "--no-deps", "proxy"); err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	if err = compose(ctx, "exec", "-T", "proxy", "nginx", "-t"); err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	if err = compose(ctx, "exec", "-T", "proxy", "nginx", "-s", "reload"); err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	if err = verifyRoute(ctx, secure, o, target); err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	window, cancel = context.WithTimeout(ctx, 20*time.Second)
	err = probe.Canary(window, secure, "https://localhost:8443", o.ES, o.Token, os.Getenv("ES_API_KEY"), o.Site)
	cancel()
	if err != nil {
		return state, rollbackAfterFailure(ctx, fmt.Errorf("post-switch canary: %w", err), restore)
	}
	config, err := os.ReadFile("deploy/nginx/bluegreen.conf")
	if err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	source, err := docker(ctx, nil, "image", "inspect", "--format", `{{index .Config.Labels "org.opencontainers.image.source-digest"}}`, resolved)
	if err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	next := State{SourceDigest: source, Current: target, Previous: state.Current, CurrentImage: resolved, PreviousImage: state.CurrentImage, ConfigHash: event.Hash(config), Schema: 1, At: time.Now().UTC()}
	b, _ := json.MarshalIndent(next, "", "  ")
	manifest := filepath.Join(dir, "release-"+next.At.Format("20060102T150405.000000000")+".json")
	if err = write(manifest, append(b, '\n')); err != nil {
		return state, rollbackAfterFailure(ctx, err, restore)
	}
	if err = write(statePath, append(b, '\n')); err != nil {
		return state, rollbackAfterFailure(ctx, errors.Join(err, os.Remove(manifest)), restore)
	}
	if state.Current != "" && state.Current != target {
		time.Sleep(2 * time.Second)
		if err = compose(ctx, "stop", "receiver-"+state.Current); err != nil {
			return next, err
		}
	}
	return next, nil
}
