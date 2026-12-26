// Package tlsconf builds the TLS settings of every connection from three files.
package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// Files names PEM files. The certificate proves who this program is; the CA
// decides whom it believes.
type Files struct{ Cert, Key, CA string }

// Server returns settings for accepting connections.
func (f Files) Server() (*tls.Config, error) {
	if _, err := f.load(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		// Read again for each connection, so that a renewed certificate is used
		// without a restart. Connections are long, so this is rare.
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return f.load() },
	}, nil
}

// Client returns settings for connecting. It believes only the CA in the file,
// not the public ones, and shows a certificate if it has one.
func (f Files) Client() (*tls.Config, error) {
	pem, err := os.ReadFile(f.CA)
	if err != nil {
		return nil, fmt.Errorf("read CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("the CA file holds no certificate")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}
	if f.Cert != "" {
		if _, err := f.load(); err != nil {
			return nil, err
		}
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return f.load() }
	}
	return cfg, nil
}

func (f Files) load() (*tls.Certificate, error) {
	c, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("load certificate: %w", err)
	}
	return &c, nil
}
