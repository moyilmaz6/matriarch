package authority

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
	"testing"
	"time"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type issuer struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newIssuer(t *testing.T) issuer {
	t.Helper()
	cert, key := sign(t, issuer{}, &x509.Certificate{IsCA: true, BasicConstraintsValid: true, Subject: pkix.Name{CommonName: "authority"}, NotAfter: time.Now().Add(time.Hour)})
	return issuer{cert, key}
}

func sign(t *testing.T, by issuer, template *x509.Certificate) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if by.cert == nil {
		by = issuer{template, key}
	}
	template.SerialNumber, template.NotBefore = big.NewInt(1), time.Now().Add(-time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, by.cert, &key.PublicKey, by.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func (i issuer) keeper(t *testing.T, trusts issuer, name, namespace, endpoint string, lasts time.Duration, uses ...x509.ExtKeyUsage) *Keeper {
	t.Helper()
	cert, key := sign(t, i, &x509.Certificate{
		Subject:     pkix.Name{CommonName: name, Organization: []string{namespace}, OrganizationalUnit: []string{endpoint}},
		NotAfter:    time.Now().Add(lasts),
		ExtKeyUsage: uses,
	})
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	k := &Keeper{}
	if err := k.Keep(Issued{
		Cert:      pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}),
		Key:       pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
		Authority: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: trusts.cert.Raw}),
	}); err != nil {
		t.Fatal(err)
	}
	return k
}

// A member that lets a stranger in, or connects to one, hands it the database's log and its votes.
func TestAMemberAndAStrangerRefuseEachOther(t *testing.T) {
	ours, another := newIssuer(t), newIssuer(t)
	const client, server = x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth
	member := ours.keeper(t, ours, "slot-0", "shop", "db", time.Hour, client, server)
	for name, c := range map[string]struct {
		peer               *Keeper
		connects, isServed bool
	}{
		"another member":           {ours.keeper(t, ours, "slot-1", "shop", "db", time.Hour, client, server), true, true},
		"another authority's":      {another.keeper(t, ours, "slot-1", "shop", "db", time.Hour, client, server), false, false},
		"another database's":       {ours.keeper(t, ours, "slot-1", "shop", "other", time.Hour, client, server), false, false},
		"another namespace's":      {ours.keeper(t, ours, "slot-1", "blog", "db", time.Hour, client, server), false, false},
		"a read replica's":         {ours.keeper(t, ours, cluster.ReplicaCertificate, "shop", "db", time.Hour, client, server), false, false},
		"one that ran out":         {ours.keeper(t, ours, "slot-1", "shop", "db", -time.Minute, client, server), false, false},
		"one that serves only":     {ours.keeper(t, ours, "slot-1", "shop", "db", time.Hour, server), false, true},
		"one that may not serve":   {ours.keeper(t, ours, "slot-1", "shop", "db", time.Hour, client), true, false},
		"one that was never given": {&Keeper{}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			if accepted, _ := handshake(t, member, c.peer); accepted != c.connects {
				t.Errorf("the member let it in: %v, want %v", accepted, c.connects)
			}
			if _, accepted := handshake(t, c.peer, member); accepted != c.isServed {
				t.Errorf("the member connected to it: %v, want %v", accepted, c.isServed)
			}
		})
	}
}

// handshake is whether the server accepts the client and the client the server.
func handshake(t *testing.T, server, client *Keeper) (bool, bool) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	served := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			served <- err
			return
		}
		defer conn.Close()
		served <- tls.Server(conn, server.TLS()).HandshakeContext(t.Context())
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = tls.Client(conn, client.TLS()).HandshakeContext(t.Context())
	if err != nil {
		conn.Close()
	}
	return <-served == nil, err == nil
}
