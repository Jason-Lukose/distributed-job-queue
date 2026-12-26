// Package devcerts makes throwaway certificates for Docker Compose and tests.
// On Kubernetes, cert-manager makes them.
package devcerts

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/tlsconf"
)

// These certificates are never renewed, so they outlive any use of them.
const validFor = 10 * 365 * 24 * time.Hour

// CA signs certificates. Its key exists only in memory, so once the program
// ends nobody can sign another.
type CA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

// NewCA makes a CA.
func NewCA() (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	template := newTemplate("jobqueue local CA")
	template.IsCA, template.BasicConstraintsValid = true, true
	template.KeyUsage = x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return &CA{cert, key, pemBlock("CERTIFICATE", der)}, err
}

func newTemplate(name string) *x509.Certificate {
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	return &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: name},
		// Clocks of containers and tests may differ a little.
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(validFor),
	}
}

func pemBlock(kind string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
}

// Write puts a new certificate into dir, with the file names that cert-manager
// uses: ca.crt, tls.crt, tls.key, and tls-combined.pem, which Kafka reads. Hosts
// are the names or IP addresses that clients connect to. The files belong to
// the user uid, unless it is negative; nobody else can read the keys.
func (ca *CA) Write(dir, name string, uid int, hosts ...string) (tlsconf.Files, error) {
	files := tlsconf.Files{Cert: filepath.Join(dir, "tls.crt"), Key: filepath.Join(dir, "tls.key"), CA: filepath.Join(dir, "ca.crt")}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return files, err
	}
	template := newTemplate(name)
	template.KeyUsage = x509.KeyUsageDigitalSignature
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if len(hosts) > 0 {
		template.ExtKeyUsage = append(template.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
		} else {
			template.DNSNames = append(template.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return files, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return files, err
	}
	certPEM, keyPEM := pemBlock("CERTIFICATE", der), pemBlock("PRIVATE KEY", keyDER)
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // the keys inside are protected
		return files, err
	}
	for path, content := range map[string][]byte{
		files.CA: ca.pem, files.Cert: certPEM, files.Key: keyPEM,
		filepath.Join(dir, "tls-combined.pem"): append(keyPEM[:len(keyPEM):len(keyPEM)], certPEM...),
	} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			return files, err
		}
		if uid >= 0 {
			if err := os.Chown(path, uid, uid); err != nil {
				return files, err
			}
		}
	}
	return files, nil
}
