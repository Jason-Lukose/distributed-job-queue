package tlsconf_test

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/Jason-Lukose/distributed-job-queue/internal/devcerts"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tlsconf"
)

// Certificates are replaced while services run, so new connections must use the
// new one.
func TestRenewedCertificateIsUsed(t *testing.T) {
	t.Parallel()
	ca, err := devcerts.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	files, err := ca.Write(dir, "first", -1, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	server, err := files.Server()
	if err != nil {
		t.Fatal(err)
	}
	client, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	lis, err := tls.Listen("tcp", "127.0.0.1:0", server)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) { _, _ = io.Copy(io.Discard, c); _ = c.Close() }(conn)
		}
	}()
	name := func() string {
		c, err := (&tls.Dialer{Config: client}).DialContext(t.Context(), "tcp", lis.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		conn := c.(*tls.Conn)
		defer func() { _ = conn.Close() }()
		return conn.ConnectionState().PeerCertificates[0].Subject.CommonName
	}
	if got := name(); got != "first" {
		t.Errorf("server showed %q, want first", got)
	}
	if _, err := ca.Write(dir, "second", -1, "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	if got := name(); got != "second" {
		t.Errorf("server showed %q, want second", got)
	}
}

func TestMissingFilesAreAnError(t *testing.T) {
	t.Parallel()
	if _, err := (tlsconf.Files{}).Server(); err == nil {
		t.Error("a server without a certificate was allowed")
	}
	if _, err := (tlsconf.Files{}).Client(); err == nil {
		t.Error("a client without a CA was allowed")
	}
}

// Kafka and others know a program by this.
func TestClientShowsItsCertificate(t *testing.T) {
	t.Parallel()
	ca, err := devcerts.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	serverFiles, err := ca.Write(t.TempDir(), "server", -1, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	clientFiles, err := ca.Write(t.TempDir(), "client", -1)
	if err != nil {
		t.Fatal(err)
	}
	server, err := serverFiles.Server()
	if err != nil {
		t.Fatal(err)
	}
	client, err := clientFiles.Client()
	if err != nil {
		t.Fatal(err)
	}
	server.ClientAuth, server.ClientCAs = tls.RequireAndVerifyClientCert, client.RootCAs
	a, b := net.Pipe()
	done := make(chan error, 1)
	go func() {
		c := tls.Client(a, withName(client, "127.0.0.1"))
		done <- c.HandshakeContext(t.Context())
		// The server speaks last. A pipe has no buffer, so somebody must read.
		_, _ = io.Copy(io.Discard, c)
	}()
	conn := tls.Server(b, server)
	defer func() { _ = b.Close() }()
	if err := errors.Join(conn.HandshakeContext(t.Context()), <-done); err != nil {
		t.Fatal(err)
	}
	if got := conn.ConnectionState().PeerCertificates[0].Subject.CommonName; got != "client" {
		t.Errorf("the server saw %q", got)
	}
}

func withName(cfg *tls.Config, name string) *tls.Config {
	cfg = cfg.Clone()
	cfg.ServerName = name
	return cfg
}
