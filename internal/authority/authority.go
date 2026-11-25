package authority

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Certificates last long and are renewed early, so they do not run out while Kubernetes is down.
const (
	AuthorityLifetime = 20 * 365 * 24 * time.Hour
	Lifetime          = 2 * 365 * 24 * time.Hour
	RenewAfter        = Lifetime / 4
)

// Authority is one cluster's certificate authority, made at its founding.
type Authority struct {
	cert *x509.Certificate
	key  crypto.Signer
}

// New makes a new authority for the named cluster.
func New(cluster string, now time.Time) (Authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Authority{}, fmt.Errorf("authority key: %w", err)
	}
	serial, err := newSerial()
	if err != nil {
		return Authority{}, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cluster},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(AuthorityLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return Authority{}, fmt.Errorf("authority certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return Authority{}, err
	}
	return Authority{cert: cert, key: key}, nil
}

// Load reads an authority back from its PEM certificate and key.
func Load(certPEM, keyPEM []byte) (Authority, error) {
	cert, err := parseCertificate(certPEM)
	if err != nil {
		return Authority{}, err
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return Authority{}, errors.New("authority key: no PEM block")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return Authority{}, fmt.Errorf("authority key: %w", err)
	}
	key, ok := parsed.(crypto.Signer)
	if !ok {
		return Authority{}, errors.New("authority key cannot sign")
	}
	return Authority{cert: cert, key: key}, nil
}

func (a Authority) PEM() (certPEM, keyPEM []byte, err error) {
	der, err := x509.MarshalPKCS8PrivateKey(a.key)
	if err != nil {
		return nil, nil, fmt.Errorf("authority key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// Holder is what a certificate names: Name is its subject's common name, DNS the names it may serve under; a certificate that ServesOnly cannot connect.
type Holder struct {
	Name       string
	DNS        []string
	ServesOnly bool
}

// Issued is a holder's certificate and key, and the authority's certificate, all PEM.
type Issued struct {
	Cert      []byte
	Key       []byte
	Authority []byte
}

// Equal says whether o holds the same bytes.
func (i Issued) Equal(o Issued) bool {
	return bytes.Equal(i.Cert, o.Cert) && bytes.Equal(i.Key, o.Key) && bytes.Equal(i.Authority, o.Authority)
}

// Issue makes a new key for the holder and signs it.
func (a Authority) Issue(h Holder, now time.Time) (Issued, error) {
	keyPEM, err := NewKey()
	if err != nil {
		return Issued{}, err
	}
	cert, err := a.Sign(h, PublicKey(keyPEM), now)
	if err != nil {
		return Issued{}, err
	}
	return Issued{Cert: cert, Key: keyPEM, Authority: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw})}, nil
}

// Sign signs the holder's public key: a certificate usable both to serve and to connect, unless the holder ServesOnly.
func (a Authority) Sign(h Holder, public crypto.PublicKey, now time.Time) ([]byte, error) {
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: h.Name},
		DNSNames:              h.DNS,
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(Lifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           uses(h),
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, public, a.key)
	if err != nil {
		return nil, fmt.Errorf("holder certificate: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

func uses(h Holder) []x509.ExtKeyUsage {
	if h.ServesOnly {
		return []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	return []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
}

// Due reports whether a certificate should be renewed: it is not this authority's, not for the public key, not the holder's or not whole, or has less than Lifetime - RenewAfter left.
func (a Authority) Due(certPEM []byte, public crypto.PublicKey, h Holder, now time.Time) bool {
	return due(a.cert, certPEM, public, h, now)
}

// DueBy is Due against the authority's certificate alone, for one who holds no authority's key.
func DueBy(authorityPEM, certPEM []byte, public crypto.PublicKey, h Holder, now time.Time) bool {
	ca, err := parseCertificate(authorityPEM)
	return err != nil || due(ca, certPEM, public, h, now)
}

func due(ca *x509.Certificate, certPEM []byte, public crypto.PublicKey, h Holder, now time.Time) bool {
	cert, err := parseCertificate(certPEM)
	if err != nil || cert.CheckSignatureFrom(ca) != nil || !pairs(cert, public) {
		return true
	}
	if cert.Subject.CommonName != h.Name || !sameNames(cert.DNSNames, h.DNS) || !slices.Equal(cert.ExtKeyUsage, uses(h)) {
		return true
	}
	return cert.NotAfter.Sub(now) < Lifetime-RenewAfter
}

func pairs(cert *x509.Certificate, public crypto.PublicKey) bool {
	key, ok := public.(interface{ Equal(crypto.PublicKey) bool })
	return ok && key.Equal(cert.PublicKey)
}

// NewKey makes a holder's key, PEM.
func NewKey() ([]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("holder key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("holder key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// PublicKey is the public half of a PEM private key; nil when it holds none.
func PublicKey(keyPEM []byte) crypto.PublicKey {
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil
	}
	key, ok := parsed.(crypto.Signer)
	if !ok {
		return nil
	}
	return key.Public()
}

// PublicPEM writes a public key as PEM.
func PublicPEM(public crypto.PublicKey) ([]byte, error) {
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return nil, fmt.Errorf("public key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), nil
}

// ParsePublic reads a PEM public key; nil when it holds none.
func ParsePublic(publicPEM []byte) crypto.PublicKey {
	block, _ := pem.Decode(publicPEM)
	if block == nil {
		return nil
	}
	public, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil
	}
	return public
}

func sameNames(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(slices.Compact(a), slices.Compact(b))
}

func parseCertificate(certPEM []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil, errors.New("certificate: no PEM block")
	}
	return x509.ParseCertificate(block.Bytes)
}

func newSerial() (*big.Int, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, fmt.Errorf("serial: %w", err)
	}
	return serial, nil
}

// File names in a holder's directory, the keys of its Secret; AuthorityFile is also the application's Secret's key, so a mounted Secret is a holder's directory.
const (
	CertFile      = "tls.crt"
	KeyFile       = "tls.key"
	AuthorityFile = endpoint.KeyAuthorityCert
	AuthorityKey  = "ca.key"
)

// Keeper is a holder's current certificate; its TLS config requires a client certificate and checks the peer's chain against the current authority, never a host name.
type Keeper struct {
	mu      sync.Mutex
	issued  Issued
	kept    bool
	pair    tls.Certificate
	roots   *x509.CertPool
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
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(i.Authority) {
		return errors.New("keep certificate: no authority certificate")
	}
	k.issued, k.pair, k.roots, k.kept = i, pair, roots, true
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
	roots := k.roots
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
	return nil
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

// WriteDir writes an issued certificate as a holder's directory, the way its Secret is mounted.
func WriteDir(dir string, i Issued) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, f := range []struct {
		name string
		data []byte
		mode os.FileMode
	}{{CertFile, i.Cert, 0o644}, {KeyFile, i.Key, 0o600}, {AuthorityFile, i.Authority, 0o644}} {
		if err := os.WriteFile(filepath.Join(dir, f.name), f.data, f.mode); err != nil {
			return err
		}
	}
	return nil
}
