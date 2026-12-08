// Command issue gives a holder a certificate without Kubernetes, for the Docker gate only: issue -authority DIR -name NAME -namespace NS -endpoint NAME [-dns A,B] [-serves-only] -out DIR, bound to the namespace and endpoint as cert-manager's are. The authority in -authority is made there when absent; the holder's files land in -out as its Secret is mounted.
package main

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/moyilmaz6/matriarch/internal/authority"
)

const (
	authorityLifetime = 20 * 365 * 24 * time.Hour
	lifetime          = 2 * 365 * 24 * time.Hour
	authorityKey      = "ca.key"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("issue", flag.ContinueOnError)
	authorityDir := flags.String("authority", "", "the authority's directory, made when it is missing")
	name := flags.String("name", "", "the holder's name")
	namespace := flags.String("namespace", "", "the database's namespace, the subject's organization")
	endpointName := flags.String("endpoint", "", "the database's endpoint, the subject's organizational unit")
	dns := flags.String("dns", "", "the holder's DNS names, separated by commas")
	servesOnly := flags.Bool("serves-only", false, "a certificate that may only serve, never connect")
	out := flags.String("out", "", "where the holder's files go")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *authorityDir == "" || *name == "" || *namespace == "" || *endpointName == "" || *out == "" {
		return errors.New("usage: issue -authority DIR -name NAME -namespace NS -endpoint NAME [-dns A,B] [-serves-only] -out DIR")
	}
	now := time.Now()
	ca, err := loadOrMake(*authorityDir, now)
	if err != nil {
		return err
	}
	holder := authority.Holder{Name: *name, Namespace: *namespace, Endpoint: *endpointName, ServesOnly: *servesOnly}
	if *dns != "" {
		holder.DNS = strings.Split(*dns, ",")
	}
	issued, err := ca.issue(holder, now)
	if err != nil {
		return err
	}
	return writeDir(*out, issued)
}

type ca struct {
	cert *x509.Certificate
	key  crypto.Signer
}

func loadOrMake(dir string, now time.Time) (ca, error) {
	certPath, keyPath := filepath.Join(dir, authority.AuthorityFile), filepath.Join(dir, authorityKey)
	certPEM, err := os.ReadFile(certPath)
	if err == nil {
		keyPEM, err := os.ReadFile(keyPath)
		if err != nil {
			return ca{}, err
		}
		return load(certPEM, keyPEM)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ca{}, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return ca{}, err
	}
	made, err := newCA(filepath.Base(abs), now)
	if err != nil {
		return ca{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(made.key)
	if err != nil {
		return ca{}, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return ca{}, err
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: made.cert.Raw}), 0o644); err != nil {
		return ca{}, err
	}
	return made, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600)
}

func newCA(name string, now time.Time) (ca, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return ca{}, err
	}
	serial, err := newSerial()
	if err != nil {
		return ca{}, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(authorityLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return ca{}, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return ca{}, err
	}
	return ca{cert: cert, key: key}, nil
}

func load(certPEM, keyPEM []byte) (ca, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return ca{}, errors.New("authority certificate: no PEM block")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return ca{}, err
	}
	block, _ = pem.Decode(keyPEM)
	if block == nil {
		return ca{}, errors.New("authority key: no PEM block")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return ca{}, err
	}
	key, ok := parsed.(crypto.Signer)
	if !ok {
		return ca{}, errors.New("authority key cannot sign")
	}
	return ca{cert: cert, key: key}, nil
}

func (a ca) issue(h authority.Holder, now time.Time) (authority.Issued, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return authority.Issued{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return authority.Issued{}, err
	}
	serial, err := newSerial()
	if err != nil {
		return authority.Issued{}, err
	}
	uses := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	if h.ServesOnly {
		uses = uses[:1]
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: h.Name, Organization: []string{h.Namespace}, OrganizationalUnit: []string{h.Endpoint}},
		DNSNames:              h.DNS,
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(lifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           uses,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, key.Public(), a.key)
	if err != nil {
		return authority.Issued{}, err
	}
	return authority.Issued{
		Cert:      pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		Key:       pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		Authority: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}),
	}, nil
}

func newSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
}

func writeDir(dir string, i authority.Issued) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, f := range []struct {
		name string
		data []byte
		mode os.FileMode
	}{{authority.CertFile, i.Cert, 0o644}, {authority.KeyFile, i.Key, 0o600}, {authority.AuthorityFile, i.Authority, 0o644}} {
		if err := os.WriteFile(filepath.Join(dir, f.name), f.data, f.mode); err != nil {
			return err
		}
	}
	return nil
}
