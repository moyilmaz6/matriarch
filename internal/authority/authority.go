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

// Holder is what a certificate names: Name is its subject's common name, DNS the names it may serve under, Namespace and Endpoint the database it belongs to, as its subject's organization and organizational unit; a certificate that ServesOnly cannot connect.
type Holder struct {
	Name       string
	DNS        []string
	Namespace  string
	Endpoint   string
	ServesOnly bool
}

// Identity is the database a certificate belongs to: its subject's one organization, the namespace, and its one organizational unit, the endpoint.
type Identity struct {
	Namespace, Endpoint string
}

// IdentityOf reads the database a certificate belongs to; a certificate that names none, or more than one, belongs to none.
func IdentityOf(c *x509.Certificate) (Identity, error) {
	o, ou := c.Subject.Organization, c.Subject.OrganizationalUnit
	if len(o) != 1 || len(ou) != 1 || o[0] == "" || ou[0] == "" {
		return Identity{}, fmt.Errorf("certificate %q names no one database: it needs one organization, the namespace, and one organizational unit, the endpoint", c.Subject.CommonName)
	}
	return Identity{Namespace: o[0], Endpoint: ou[0]}, nil
}

// Issued is a holder's certificate and key, and the certificate of the authority that issued it, all PEM: a holder's Secret as cert-manager keeps it.
type Issued struct {
	Cert      []byte
	Key       []byte
	Authority []byte
}

// Equal says whether o holds the same bytes.
func (i Issued) Equal(o Issued) bool {
	return bytes.Equal(i.Cert, o.Cert) && bytes.Equal(i.Key, o.Key) && bytes.Equal(i.Authority, o.Authority)
}

// File names in a holder's directory, the keys of its Secret; AuthorityFile is also the application's Secret's key, so a mounted Secret is a holder's directory.
const (
	CertFile      = "tls.crt"
	KeyFile       = "tls.key"
	AuthorityFile = endpoint.KeyAuthorityCert
)

// Keeper is a holder's current certificate; its TLS config requires a client certificate and checks the peer's chain against the current authority, never a host name.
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

// Keep makes the issued certificate the current one.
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

// Current is the certificate kept now; false before the first Keep.
func (k *Keeper) Current() (Issued, bool) {
	k.refresh()
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.issued, k.kept
}

// TLS is one config for both sides of a connection; it is never nil, and its handshakes fail until the first Keep.
func (k *Keeper) TLS() *tls.Config {
	config := k.side(x509.ExtKeyUsageServerAuth)
	config.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return k.side(x509.ExtKeyUsageClientAuth), nil
	}
	return config
}

// side is the config for one side, whose peer must hold the given use.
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

// MemberNames is a regular expression for the subject, as Postgres reads it in RFC 2253, of every member of the database the certificate belongs to: the certificate's own subject with any slot's name in place of its common name.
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

// Leaf is the holder's certificate in a holder's directory as read.
func (i Issued) Leaf() (*x509.Certificate, error) {
	pair, err := tls.X509KeyPair(i.Cert, i.Key)
	if err != nil {
		return nil, err
	}
	return pair.Leaf, nil
}

// FromDir is the Keeper of a holder whose files sit in dir; it reads them again at most once a second and keeps the last good pair when a read fails.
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

// ReadDir reads a holder's directory as it is now.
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
