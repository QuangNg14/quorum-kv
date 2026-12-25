package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestPartialTLSFlagsFail guards against a node that starts in plaintext
// because one of the flags was left out.
func TestPartialTLSFlagsFail(t *testing.T) {
	if conf, err := (tlsFiles{}).peerConfig(); conf != nil || err != nil {
		t.Errorf("no flags: %v, %v; want plaintext", conf, err)
	}
	for _, f := range []tlsFiles{{cert: "c", key: "k"}, {ca: "ca"}, {cert: "c", ca: "ca"}} {
		if _, err := f.peerConfig(); err == nil {
			t.Errorf("peer flags %+v were accepted", f)
		}
	}
	for _, f := range []tlsFiles{{cert: "c"}, {ca: "ca"}, {key: "k", ca: "ca"}} {
		if _, err := f.clientConfig(); err == nil {
			t.Errorf("client flags %+v were accepted", f)
		}
	}
}

// TestTLSConfigsVerifyClients checks the setting that turns TLS into
// authentication: without it, both ports would encrypt but accept anyone.
func TestTLSConfigsVerifyClients(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, kind string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: b}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cert, priv := write("cert.pem", "CERTIFICATE", der), write("key.pem", "PRIVATE KEY", keyDER)
	all, noCA := tlsFiles{cert: cert, key: priv, ca: cert}, tlsFiles{cert: cert, key: priv}

	peer, err := all.peerConfig()
	if err != nil || peer.ClientAuth != tls.RequireAndVerifyClientCert || peer.ClientCAs == nil || peer.RootCAs == nil {
		t.Errorf("peer config does not verify both sides: %+v, %v", peer, err)
	}
	client, err := all.clientConfig()
	if err != nil || client.ClientAuth != tls.RequireAndVerifyClientCert || client.ClientCAs == nil {
		t.Errorf("client config with a CA does not verify clients: %+v, %v", client, err)
	}
	if open, err := noCA.clientConfig(); err != nil || open.ClientAuth != tls.NoClientCert {
		t.Errorf("client config without a CA: %+v, %v; want server-only TLS", open, err)
	}
	if _, err := (tlsFiles{cert: cert, key: priv, ca: priv}).peerConfig(); err == nil {
		t.Error("a CA file without a certificate was accepted")
	}
}
