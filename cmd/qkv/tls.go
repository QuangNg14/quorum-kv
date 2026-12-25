package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// tlsFiles names PEM files. They are read once at startup, so rotating a
// certificate takes a rolling restart.
type tlsFiles struct {
	cert, key, ca string
}

// peerConfig returns mutual TLS for Raft traffic, or nil if no file is
// given. A partial set is an error, because running without verification
// when an operator asked for TLS would be worse than not starting.
func (f tlsFiles) peerConfig() (*tls.Config, error) {
	if f == (tlsFiles{}) {
		return nil, nil
	}
	if f.cert == "" || f.key == "" || f.ca == "" {
		return nil, errors.New("-peer-cert, -peer-key and -peer-ca must be given together")
	}
	conf, pool, err := f.load()
	if err != nil {
		return nil, err
	}
	conf.RootCAs, conf.ClientCAs, conf.ClientAuth = pool, pool, tls.RequireAndVerifyClientCert
	return conf, nil
}

// clientConfig returns TLS for the client API, or nil if no file is given.
// With a CA it also requires client certificates.
func (f tlsFiles) clientConfig() (*tls.Config, error) {
	if f == (tlsFiles{}) {
		return nil, nil
	}
	if f.cert == "" || f.key == "" {
		return nil, errors.New("-tls-cert and -tls-key must be given together, and -tls-client-ca needs both")
	}
	conf, pool, err := f.load()
	if err != nil {
		return nil, err
	}
	if pool != nil {
		conf.ClientCAs, conf.ClientAuth = pool, tls.RequireAndVerifyClientCert
	}
	return conf, nil
}

func (f tlsFiles) load() (*tls.Config, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(f.cert, f.key)
	if err != nil {
		return nil, nil, err
	}
	conf := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	if f.ca == "" {
		return conf, nil, nil
	}
	pem, err := os.ReadFile(f.ca)
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, nil, fmt.Errorf("%s holds no PEM certificate", f.ca)
	}
	return conf, pool, nil
}
