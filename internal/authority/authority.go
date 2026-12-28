// Package authority reads the certificates cert-manager issues and checks that a peer's is of the same database.
package authority

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

type Holder struct {
	Name       string
	DNS        []string
	Namespace  string
	Endpoint   string
	ServesOnly bool
}

type Identity struct {
	Namespace, Endpoint string
}

func IdentityOf(c *x509.Certificate) (Identity, error) {
	o, ou := c.Subject.Organization, c.Subject.OrganizationalUnit
	if len(o) != 1 || len(ou) != 1 || o[0] == "" || ou[0] == "" {
		return Identity{}, fmt.Errorf("certificate %q names no one database: it needs one organization, the namespace, and one organizational unit, the endpoint", c.Subject.CommonName)
	}
	return Identity{Namespace: o[0], Endpoint: ou[0]}, nil
}

type Issued struct {
	Cert      []byte
	Key       []byte
	Authority []byte
}

func (i Issued) Equal(o Issued) bool {
	return bytes.Equal(i.Cert, o.Cert) && bytes.Equal(i.Key, o.Key) && bytes.Equal(i.Authority, o.Authority)
}

const (
	CertFile      = "tls.crt"
	KeyFile       = "tls.key"
	AuthorityFile = endpoint.KeyAuthorityCert
)

type Keeper struct {
	mu      sync.Mutex
	issued  Issued
	kept    bool
	pair    tls.Certificate
	roots   *x509.CertPool
	own     Identity
	dir     string
	checked time.Time
}

func (k *Keeper) Keep(i Issued) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keep(i)
}

func (k *Keeper) keep(i Issued) error {
	pair, err := tls.X509KeyPair(i.Cert, i.Key)
	if err != nil {
		return fmt.Errorf("keep certificate: %w", err)
	}
	own, err := IdentityOf(pair.Leaf)
	if err != nil {
		return fmt.Errorf("keep certificate: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(i.Authority) {
		return errors.New("keep certificate: no authority certificate")
	}
	k.issued, k.pair, k.roots, k.own, k.kept = i, pair, roots, own, true
	return nil
}

func (k *Keeper) Current() (Issued, bool) {
	k.refresh()
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.issued, k.kept
}

func (k *Keeper) TLS() *tls.Config {
	config := k.side(x509.ExtKeyUsageServerAuth)
	config.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return k.side(x509.ExtKeyUsageClientAuth), nil
	}
	return config
}

func (k *Keeper) side(peerUse x509.ExtKeyUsage) *tls.Config {
	return &tls.Config{
		MinVersion:           tls.VersionTLS13,
		ClientAuth:           tls.RequireAnyClientCert,
		InsecureSkipVerify:   true,
		GetCertificate:       func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return k.certificate() },
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return k.certificate() },
		VerifyConnection: func(cs tls.ConnectionState) error {
			return k.verify(cs.PeerCertificates, peerUse)
		},
	}
}

func (k *Keeper) certificate() (*tls.Certificate, error) {
	k.refresh()
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.kept {
		return nil, errors.New("no certificate kept yet")
	}
	pair := k.pair
	return &pair, nil
}

func (k *Keeper) verify(peer []*x509.Certificate, use x509.ExtKeyUsage) error {
	if len(peer) == 0 {
		return errors.New("the peer presented no certificate")
	}
	k.refresh()
	k.mu.Lock()
	roots, own := k.roots, k.own
	k.mu.Unlock()
	if roots == nil {
		return errors.New("no authority kept yet")
	}
	intermediates := x509.NewCertPool()
	for _, c := range peer[1:] {
		intermediates.AddCert(c)
	}
	if _, err := peer[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		CurrentTime:   time.Now(),
		KeyUsages:     []x509.ExtKeyUsage{use},
	}); err != nil {
		return err
	}
	if peer[0].Subject.CommonName == cluster.ReplicaCertificate {
		return errors.New("a read replica's certificate only serves its region's clients")
	}
	theirs, err := IdentityOf(peer[0])
	if err != nil {
		return err
	}
	if theirs != own {
		return fmt.Errorf("the peer's certificate is of endpoint %s in namespace %s, not of this one, %s in %s", theirs.Endpoint, theirs.Namespace, own.Endpoint, own.Namespace)
	}
	return nil
}

func MemberNames(c *x509.Certificate) (string, error) {
	if _, err := IdentityOf(c); err != nil {
		return "", err
	}
	subject, cn := c.Subject.String(), "CN="+c.Subject.CommonName
	i := strings.Index(subject, cn)
	if c.Subject.CommonName == "" || i < 0 || strings.Count(subject, cn) != 1 {
		return "", fmt.Errorf("certificate subject %q names no one common name", subject)
	}
	return "^" + regexp.QuoteMeta(subject[:i]) + "CN=slot-[0-9]+" + regexp.QuoteMeta(subject[i+len(cn):]) + "$", nil
}

func (i Issued) Leaf() (*x509.Certificate, error) {
	pair, err := tls.X509KeyPair(i.Cert, i.Key)
	if err != nil {
		return nil, err
	}
	return pair.Leaf, nil
}

func FromDir(dir string) (*Keeper, error) {
	k := &Keeper{dir: dir}
	i, err := ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if err := k.keep(i); err != nil {
		return nil, err
	}
	k.checked = time.Now()
	return k, nil
}

func (k *Keeper) refresh() {
	if k.dir == "" {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	if now.Sub(k.checked) < time.Second {
		return
	}
	k.checked = now
	i, err := ReadDir(k.dir)
	if err != nil || i.Equal(k.issued) {
		return
	}
	_ = k.keep(i)
}

func ReadDir(dir string) (Issued, error) {
	var i Issued
	for file, into := range map[string]*[]byte{CertFile: &i.Cert, KeyFile: &i.Key, AuthorityFile: &i.Authority} {
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil {
			return Issued{}, err
		}
		*into = data
	}
	return i, nil
}
