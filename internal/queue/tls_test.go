package queue

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTestPKI(t *testing.T) (caPath, certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "relay-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caTemplate, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}

	caPath = filepath.Join(dir, "ca.pem")
	certPath = filepath.Join(dir, "server.pem")
	keyPath = filepath.Join(dir, "server-key.pem")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatalf("write CA: %v", err)
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return caPath, certPath, keyPath
}

func TestBuildTLSConfigVerifiesCertificates(t *testing.T) {
	caPath, certPath, keyPath := writeTestPKI(t)

	serverCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("load server keypair: %v", err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
	})
	if err != nil {
		t.Fatalf("listen TLS: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				tlsConn := c.(*tls.Conn)
				_ = tlsConn.Handshake()
				_ = tlsConn.Close()
			}(conn)
		}
	}()

	clientTLS, err := buildTLSConfig(TLSConfig{
		Enabled:  true,
		CAFile:   caPath,
		CertFile: certPath,
		KeyFile:  keyPath,
	}, ln.Addr().String())
	if err != nil {
		t.Fatalf("buildTLSConfig: %v", err)
	}
	if clientTLS.MinVersion < tls.VersionTLS12 || clientTLS.InsecureSkipVerify {
		t.Fatalf("TLS config = min=%d insecureSkipVerify=%v", clientTLS.MinVersion, clientTLS.InsecureSkipVerify)
	}
	if len(clientTLS.Certificates) != 1 || clientTLS.RootCAs == nil {
		t.Fatalf("TLS config missing client cert or roots")
	}
	conn, err := tls.Dial("tcp", ln.Addr().String(), clientTLS)
	if err != nil {
		t.Fatalf("verified TLS dial failed: %v", err)
	}
	_ = conn.Close()

	wrongName := clientTLS.Clone()
	wrongName.ServerName = "wrong.example"
	if conn, err := tls.Dial("tcp", ln.Addr().String(), wrongName); err == nil {
		_ = conn.Close()
		t.Fatal("TLS dial with wrong server name unexpectedly succeeded")
	}

	// Without the test CA, the self-signed test chain must not verify.
	noCA, err := buildTLSConfig(TLSConfig{Enabled: true, ServerName: "localhost"}, ln.Addr().String())
	if err != nil {
		t.Fatalf("buildTLSConfig without CA: %v", err)
	}
	if conn, err := tls.Dial("tcp", ln.Addr().String(), noCA); err == nil {
		_ = conn.Close()
		t.Fatal("TLS dial without trusted CA unexpectedly succeeded")
	}
}

func TestNewClientWiresAuthAndTLS(t *testing.T) {
	caPath, _, _ := writeTestPKI(t)
	client, err := NewClient(ClientOptions{
		Addr:     "127.0.0.1:6380",
		Username: "relay-user",
		Password: "relay-password",
		DB:       2,
		TLS: TLSConfig{
			Enabled:    true,
			CAFile:     caPath,
			ServerName: "redis.internal",
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()
	opts := client.rdb.Options()
	if opts.Username != "relay-user" || opts.Password != "relay-password" || opts.DB != 2 {
		t.Fatalf("auth options = user=%q passwordSet=%v db=%d", opts.Username, opts.Password != "", opts.DB)
	}
	if opts.TLSConfig == nil || opts.TLSConfig.ServerName != "redis.internal" || opts.TLSConfig.InsecureSkipVerify {
		t.Fatalf("TLS options = %+v", opts.TLSConfig)
	}

	plain, err := NewClient(ClientOptions{Addr: "127.0.0.1:6379"})
	if err != nil {
		t.Fatalf("plain NewClient: %v", err)
	}
	defer plain.Close()
	if plain.rdb.Options().TLSConfig != nil {
		t.Fatal("plain client unexpectedly has TLS configured")
	}
}

func TestBuildTLSConfigErrors(t *testing.T) {
	caPath, certPath, _ := writeTestPKI(t)
	dir := t.TempDir()
	badCA := filepath.Join(dir, "bad-ca.pem")
	if err := os.WriteFile(badCA, []byte("not a certificate"), 0o600); err != nil {
		t.Fatalf("write bad CA: %v", err)
	}
	tests := []struct {
		name string
		cfg  TLSConfig
		want string
	}{
		{"missing CA file", TLSConfig{Enabled: true, CAFile: filepath.Join(dir, "missing.pem"), ServerName: "localhost"}, "read REDIS_TLS_CA_FILE"},
		{"invalid CA PEM", TLSConfig{Enabled: true, CAFile: badCA, ServerName: "localhost"}, "valid PEM certificate"},
		{"cert without key", TLSConfig{Enabled: true, CAFile: caPath, CertFile: certPath, ServerName: "localhost"}, "must be set together"},
		{"missing key file", TLSConfig{Enabled: true, CAFile: caPath, CertFile: certPath, KeyFile: filepath.Join(dir, "missing.key"), ServerName: "localhost"}, "load Redis client certificate/key"},
		{"missing server name and invalid addr", TLSConfig{Enabled: true, CAFile: caPath}, "server name"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildTLSConfig(tc.cfg, "not-an-address")
			if tc.cfg.ServerName != "" {
				_, err = buildTLSConfig(tc.cfg, "127.0.0.1:6379")
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}
}
