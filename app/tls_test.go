package app

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseBoolOption(t *testing.T) {
	tests := []struct {
		in   string
		want bool
		ok   bool
	}{
		{"on", true, true},
		{"OFF", false, true},
		{"true", true, true},
		{"False", false, true},
		{"1", true, true},
		{"0", false, true},
		{"yes", true, true},
		{"no", false, true},
		{"maybe", false, false},
		{"", false, false},
	}
	for _, tt := range tests {
		got, ok := ParseBoolOption(tt.in)
		if got != tt.want || ok != tt.ok {
			t.Fatalf("ParseBoolOption(%q)=%v,%v want %v,%v", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestTLSConfig(t *testing.T) {
	dir := t.TempDir()
	caFile, certFile, keyFile := writeTestCerts(t, dir)

	c := DBConfig{Type: "mysql", Host: "db.example.com", Options: map[string]string{
		"tls": "on", "tls_ca": caFile, "tls_cert": certFile, "tls_key": keyFile, "tls_server_name": "sn.example.com",
	}}
	cfg, err := c.TLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg == nil || cfg.ServerName != "sn.example.com" || cfg.RootCAs == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("unexpected tls config: %+v", cfg)
	}

	off := DBConfig{Type: "mysql", Options: map[string]string{"tls": "off"}}
	if cfg, err := off.TLSConfig(); err != nil || cfg != nil {
		t.Fatalf("tls=off: cfg=%v err=%v", cfg, err)
	}

	esTLS := DBConfig{Type: "elasticsearch", Host: "es.example.com", Options: map[string]string{"tls": "on"}}
	if !esTLS.TLSEnabled() {
		t.Fatal("tls=on should enable TLS for es")
	}
	cfg, err = esTLS.TLSConfig()
	if err != nil || cfg == nil || cfg.ServerName != "es.example.com" {
		t.Fatalf("es tls: cfg=%v err=%v", cfg, err)
	}
	// 旧记录兼容：仅有 scheme=https 时仍视为开启 TLS
	legacy := DBConfig{Type: "elasticsearch", Host: "legacy.es", Options: map[string]string{"scheme": "https"}}
	if !legacy.TLSEnabled() {
		t.Fatal("legacy scheme=https should still enable TLS")
	}

	insecure := DBConfig{Type: "risingwave", Host: "rw", Options: map[string]string{"tls": "true", "tls_insecure": "1"}}
	cfg, err = insecure.TLSConfig()
	if err != nil || cfg == nil || !cfg.InsecureSkipVerify {
		t.Fatalf("insecure: cfg=%v err=%v", cfg, err)
	}

	if _, err := (DBConfig{Type: "mysql", Options: map[string]string{"tls": "on", "tls_cert": certFile}}).TLSConfig(); err == nil {
		t.Fatal("tls_cert alone should fail")
	}
	if _, err := (DBConfig{Type: "mysql", Options: map[string]string{"tls": "on", "tls_ca": filepath.Join(dir, "missing.pem")}}).TLSConfig(); err == nil {
		t.Fatal("missing ca should fail")
	}
}

func TestCreateSQLWithTLS(t *testing.T) {
	c := DBConfig{
		Name: "db", Type: "mysql", Host: "h", Port: 3306, User: "u", Database: "d",
		Options: map[string]string{"tls": "on", "tls_ca": "/ca.pem", "tls_insecure": "false"},
	}
	want := "CREATE DATABASE `db` WITH (type = 'mysql', host = 'h', port = 3306, user = 'u', password = '', database = 'd', tls = 'on', tls_ca = '/ca.pem', tls_insecure = 'false')"
	if got := c.createSQL(); got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func writeTestCerts(t *testing.T, dir string) (caFile, certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.pem")
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: b}), 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, certFile, keyFile
}
