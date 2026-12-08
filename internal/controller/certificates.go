package controller

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/authority"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
)

// Every certificate comes from the config's cert-manager issuer: an ECDSA P-256 key made again at each renewal, two years long, renewed with a year and a half left, so it does not run out while Kubernetes is down.
const (
	certificateDuration    = "17520h"
	certificateRenewBefore = "13140h"
	certificateGroup       = "cert-manager.io"
	// annotationCertificate is how cert-manager marks a Secret it keeps with the Certificate's name.
	annotationCertificate = "cert-manager.io/certificate-name"
)

// certificate is the Certificate that keeps the holder's Secret of the name, from the config's issuer, bound to the config's namespace and endpoint; labels go on both.
func certificate(cfg config.Config, h authority.Holder, name string, labels kube.Labels) kube.Certificate {
	h.Namespace, h.Endpoint = cfg.Kubernetes.Namespace, cfg.EndpointName()
	usages := []string{"digital signature", "server auth", "client auth"}
	if h.ServesOnly {
		usages = usages[:2]
	}
	return kube.Certificate{
		Meta: kube.Meta{Name: name, Namespace: cfg.Kubernetes.Namespace, Labels: maps.Clone(labels)},
		Spec: kube.CertificateSpec{
			SecretName:     name,
			SecretTemplate: &kube.SecretTemplate{Labels: maps.Clone(labels)},
			IssuerRef:      kube.IssuerRef{Name: cfg.Certificates.Issuer.Name, Kind: cfg.Certificates.Issuer.Kind, Group: certificateGroup},
			CommonName:     h.Name,
			Subject:        &kube.CertificateSubject{Organizations: []string{h.Namespace}, OrganizationalUnits: []string{h.Endpoint}},
			DNSNames:       slices.Clone(h.DNS),
			Usages:         usages,
			Duration:       certificateDuration,
			RenewBefore:    certificateRenewBefore,
			PrivateKey:     &kube.CertificatePrivateKey{Algorithm: "ECDSA", Size: 256, RotationPolicy: "Always"},
		},
	}
}

// sameCertificate is whether have asks cert-manager for what want asks; the Secret's labels may hold more than want's.
func sameCertificate(have, want kube.Certificate) bool {
	h, w := have.Spec, want.Spec
	issuer := func(r kube.IssuerRef) kube.IssuerRef {
		return kube.IssuerRef{Name: r.Name, Kind: cmp.Or(r.Kind, config.IssuerKind), Group: cmp.Or(r.Group, certificateGroup)}
	}
	duration := func(s string) time.Duration {
		d, err := time.ParseDuration(s)
		if err != nil {
			return -1
		}
		return d
	}
	var labels kube.Labels
	if h.SecretTemplate != nil {
		labels = h.SecretTemplate.Labels
	}
	subject := func(s *kube.CertificateSubject) kube.CertificateSubject {
		if s == nil {
			return kube.CertificateSubject{}
		}
		return *s
	}
	hs, ws := subject(h.Subject), subject(w.Subject)
	return h.SecretName == w.SecretName && issuer(h.IssuerRef) == issuer(w.IssuerRef) && h.CommonName == w.CommonName &&
		slices.Equal(hs.Organizations, ws.Organizations) && slices.Equal(hs.OrganizationalUnits, ws.OrganizationalUnits) &&
		sameSet(h.DNSNames, w.DNSNames) && sameSet(h.Usages, w.Usages) &&
		duration(h.Duration) == duration(w.Duration) && duration(h.RenewBefore) == duration(w.RenewBefore) &&
		h.PrivateKey != nil && *h.PrivateKey == *w.PrivateKey && hasLabels(labels, w.SecretTemplate.Labels)
}

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(slices.Compact(a), slices.Compact(b))
}

// hasLabels is whether have carries every label of want.
func hasLabels(have, want kube.Labels) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// owned is whether meta names owner among its owners.
func owned(meta kube.Meta, owner kube.ObjectRef) bool {
	return owner.UID == "" || slices.ContainsFunc(meta.OwnerReferences, func(r kube.OwnerReference) bool { return r.UID == owner.UID })
}

// complete is whether a holder's Secret holds its certificate, its key and its issuer's certificate.
func complete(secret kube.Secret) bool {
	return len(secret.Data[KeyCert]) > 0 && len(secret.Data[KeyKey]) > 0 && len(secret.Data[endpoint.KeyAuthorityCert]) > 0
}

// takeIn gives a Secret cert-manager keeps the labels and the Postgres object as an owner that is not its controller, so it goes with that object as everything else of the database does.
func takeIn(ctx context.Context, k Kubernetes, owner kube.ObjectRef, secret kube.Secret, labels kube.Labels) error {
	secret.Meta.Labels = maps.Clone(secret.Meta.Labels)
	if secret.Meta.Labels == nil {
		secret.Meta.Labels = kube.Labels{}
	}
	maps.Copy(secret.Meta.Labels, labels)
	if !owned(secret.Meta, owner) {
		secret.Meta.OwnerReferences = owners(secret.Meta.OwnerReferences, ownerReference(owner, false))
	}
	if err := k.UpdateSecret(ctx, secret); err != nil {
		return fmt.Errorf("take in secret %s: %w", secret.Meta.Name, err)
	}
	return nil
}

// ask makes the Certificate want, or brings have in line with it, when it is not as want asks.
func ask(ctx context.Context, k Kubernetes, have kube.Certificate, found bool, want kube.Certificate) error {
	switch {
	case !found:
		err := k.CreateCertificate(ctx, want)
		if errors.Is(err, kube.ErrNotFound) {
			return fmt.Errorf("create certificate %s: Kubernetes has no Certificate resource; Matriarch needs cert-manager", want.Meta.Name)
		}
		if err != nil {
			return fmt.Errorf("create certificate %s: %w", want.Meta.Name, err)
		}
	case !sameCertificate(have, want):
		want.Meta.ResourceVersion = have.Meta.ResourceVersion
		if err := k.UpdateCertificate(ctx, want); err != nil {
			return fmt.Errorf("update certificate %s: %w", want.Meta.Name, err)
		}
	}
	return nil
}

// holding is a holder's Certificate as the round wants it, and its Certificate and Secret as the round read them; listed is whether the Secret was among the cluster's own.
type holding struct {
	want                   kube.Certificate
	cert                   kube.Certificate
	secret                 kube.Secret
	certFound, secretFound bool
	listed                 bool
}

func (h holding) held() bool { return h.secretFound && complete(h.secret) }

// due is whether the Certificate is missing or not as wanted, or the Secret is there and not yet taken in.
func (h holding) due(owner kube.ObjectRef) bool {
	taken := h.listed && hasLabels(h.secret.Meta.Labels, h.want.Spec.SecretTemplate.Labels) && owned(h.secret.Meta, owner)
	return !h.certFound || !sameCertificate(h.cert, h.want) || h.secretFound && !taken
}

// issuing is why the Secret does not hold the certificate yet, as cert-manager says it; empty once it does.
func (h holding) issuing() string {
	if h.held() {
		return ""
	}
	for _, c := range h.cert.Status.Conditions {
		if c.Type == "Ready" && c.Status == "False" && c.Message != "" {
			return c.Message
		}
	}
	return fmt.Sprintf("cert-manager has not put it in Secret %s yet", h.want.Spec.SecretName)
}

// holding reads the Certificate of want and its Secret; one of either not Matriarch's joins k.Foreign, and a Secret cert-manager keeps for the Certificate counts as Matriarch's.
func (c *Cluster) holding(ctx context.Context, k *housekeeping.Knowledge, want kube.Certificate) (holding, error) {
	h := holding{want: want}
	name, secretName := want.Meta.Name, want.Spec.SecretName
	cert, err := c.kube.GetCertificate(ctx, name)
	if err == nil && cert.Meta.Labels[LabelManagedBy] == ManagedBy {
		h.cert, h.certFound = cert, true
	} else if err := notOurs(k, "Certificate", name, cert.Meta, err); err != nil {
		return h, err
	}
	secret, listed := c.seen.secrets[secretName]
	if !listed {
		secret, err = c.kube.GetSecret(ctx, secretName)
		switch {
		case errors.Is(err, kube.ErrNotFound):
			return h, nil
		case err != nil:
			return h, fmt.Errorf("get secret %s: %w", secretName, err)
		case secret.Meta.Labels[LabelManagedBy] != ManagedBy && secret.Meta.Annotations[annotationCertificate] != name:
			k.Foreign = append(k.Foreign, "Secret "+secretName)
			return h, nil
		}
	}
	h.secret, h.secretFound, h.listed = secret, true, listed
	return h, nil
}

// observeSecrets reads each holder's Certificate and Secret, of every slot with a disk or a pod and a replica install's read replicas', the admin password in the config's Secret, and the application's Secret against them.
func (c *Cluster) observeSecrets(ctx context.Context, k *housekeeping.Knowledge) error {
	cfg := c.seen.cfg.Config
	mark, name, endpointName := c.foundingMark(), c.cfg.Name, c.cfg.EndpointName()
	if c.claimRuns() {
		mark = ""
	}
	c.seen.holdings = map[string]holding{}
	read := func(want kube.Certificate) (holding, error) {
		h, err := c.holding(ctx, k, want)
		c.seen.holdings[want.Meta.Name] = h
		return h, err
	}
	for i := range k.Slots {
		if k.Slots[i].Disk == "" && !k.Slots[i].Pod.Exists {
			continue
		}
		h, err := read(certificate(cfg, SlotHolder(cfg, i), HolderSecret(name, SlotHost(i)), c.clusterLabels()))
		if err != nil {
			return err
		}
		k.Slots[i].Due, k.Slots[i].Issuing = h.due(c.owner), h.issuing()
		if h.held() && c.seen.endpointCA == nil && !c.cfg.Replicas() {
			c.seen.endpointCA = h.secret.Data[endpoint.KeyAuthorityCert]
		}
	}
	for i := range k.ReplicaSlots {
		if k.ReplicaSlots[i].Disk == "" && !k.ReplicaSlots[i].Pod.Exists {
			continue
		}
		h, err := read(certificate(cfg, ReplicaHolder(cfg, i), HolderSecret(name, ReplicaHost(i)), c.clusterLabels()))
		if err != nil {
			return err
		}
		k.ReplicaSlots[i].Due, k.ReplicaSlots[i].Issuing = h.due(c.owner), h.issuing()
	}
	if c.cfg.Replicas() {
		h, err := read(certificate(cfg, ReplicaCertificateHolder(endpointName), ReplicaKeySecret(name), c.clusterLabels()))
		if err != nil {
			return err
		}
		k.Shared.ReplicaDue, k.Shared.ReplicaIssuing = h.due(c.owner), h.issuing()
		if h.held() {
			c.seen.endpointCA = h.secret.Data[endpoint.KeyAuthorityCert]
		}
	}
	k.Shared.Authority = c.seen.endpointCA != nil
	password, why, err := c.password(ctx)
	if err != nil {
		return err
	}
	c.seen.password, k.Shared.Password = password, why
	secret, found, err := c.secret(ctx, k, endpoint.AppSecret(endpointName))
	if err != nil {
		return err
	}
	c.seen.appSecret = secret
	k.Shared.App = judge(found, secret, mark)
	if k.Shared.App == housekeeping.Made && c.seen.endpointCA != nil {
		write, read := ConnectionStrings(cfg, string(secret.Data[endpoint.KeyPassword]))
		behind := !bytes.Equal(secret.Data[endpoint.KeyAuthorityCert], c.seen.endpointCA) || string(secret.Data[endpoint.KeyURI]) != write || string(secret.Data[endpoint.KeyReadURI]) != read ||
			password != "" && password != string(secret.Data[endpoint.KeyPassword])
		if behind {
			k.Shared.App = housekeeping.Behind
		}
	}
	return nil
}

// password is the admin password in the config's Secret, or why it cannot be used: the Secret holds it, not empty and printable ASCII.
func (c *Cluster) password(ctx context.Context) (password, why string, err error) {
	name := c.seen.cfg.App.PasswordSecret
	secret, found, err := c.getSecret(ctx, name)
	if err != nil {
		return "", "", err
	}
	p := secret.Data[endpoint.KeyPassword]
	switch {
	case !found:
		return "", fmt.Sprintf("the password Secret %s is not in the namespace", name), nil
	case len(p) == 0:
		return "", fmt.Sprintf("the password Secret %s holds no %s", name, endpoint.KeyPassword), nil
	case slices.ContainsFunc(p, func(b byte) bool { return b < 0x20 || b > 0x7e }):
		return "", fmt.Sprintf("the password in Secret %s is not printable ASCII", name), nil
	}
	return string(p), "", nil
}

// makeApp writes the application's Secret: the connection strings with the admin password from the config's Secret, and the certificate the application verifies the endpoint against.
func (c *Cluster) makeApp(ctx context.Context) error {
	if c.seen.endpointCA == nil {
		return errors.New("the application's secret waits for a certificate from cert-manager")
	}
	if c.seen.password == "" {
		return errors.New("the application's secret waits for the admin password")
	}
	write, read := ConnectionStrings(c.seen.cfg.Config, c.seen.password)
	data := map[string][]byte{
		endpoint.KeyURI: []byte(write), endpoint.KeyReadURI: []byte(read),
		endpoint.KeyUsername: []byte(cluster.AdminUser), endpoint.KeyDatabase: []byte(cluster.AdminDatabase), endpoint.KeyPassword: []byte(c.seen.password),
		endpoint.KeyAuthorityCert: c.seen.endpointCA,
	}
	return c.put(ctx, endpoint.AppSecret(c.cfg.EndpointName()), c.endpointLabels(), c.seen.appSecret, data, c.foundingMark())
}

func (c *Cluster) issue(ctx context.Context, change housekeeping.Issue) error {
	host := SlotHost(change.Slot)
	if change.Replica {
		host = ReplicaHost(change.Slot)
	}
	return c.certify(ctx, HolderSecret(c.cfg.Name, host))
}

// certify asks cert-manager for the holder's certificate as the round wants it, and takes its Secret in once cert-manager made it.
func (c *Cluster) certify(ctx context.Context, name string) error {
	h, ok := c.seen.holdings[name]
	if !ok {
		return fmt.Errorf("certificate %s is not of this round", name)
	}
	if err := ask(ctx, c.kube, h.cert, h.certFound, h.want); err != nil {
		return err
	}
	if h.secretFound && h.due(c.owner) {
		return takeIn(ctx, c.kube, c.owner, h.secret, h.want.Spec.SecretTemplate.Labels)
	}
	return nil
}

// ControllerCertificate names the Certificate and Secret of the controller's own certificate for the config.
func ControllerCertificate(name string) string { return HolderSecret(name, ControllerHolder) }

// keepCertificate asks cert-manager for the controller's own certificate, takes its Secret in, and keeps what the Secret holds once it holds all of it.
func (c *Controller) keepCertificate(ctx context.Context) error {
	if c.keeper == nil {
		return nil
	}
	name, labels := ControllerCertificate(c.cfg.Name), kube.Labels{LabelManagedBy: ManagedBy}
	want := certificate(c.now, authority.Holder{Name: ControllerHolder}, name, labels)
	have, err := c.kube.GetCertificate(ctx, name)
	found := err == nil
	switch {
	case err != nil && !errors.Is(err, kube.ErrNotFound):
		return fmt.Errorf("get certificate %s: %w", name, err)
	case found && have.Meta.Labels[LabelManagedBy] != ManagedBy:
		return fmt.Errorf("certificate %s carries a name of this database's but is not Matriarch's", name)
	}
	if err := ask(ctx, c.kube, have, found, want); err != nil && !errors.Is(err, kube.ErrConflict) {
		return err
	}
	secret, err := c.kube.GetSecret(ctx, name)
	switch {
	case errors.Is(err, kube.ErrNotFound):
		return fmt.Errorf("cert-manager has not put the controller's certificate in Secret %s yet", name)
	case err != nil:
		return fmt.Errorf("get secret %s: %w", name, err)
	case secret.Meta.Labels[LabelManagedBy] != ManagedBy && secret.Meta.Annotations[annotationCertificate] != name:
		return fmt.Errorf("secret %s carries a name of this database's but is not Matriarch's", name)
	}
	if !hasLabels(secret.Meta.Labels, kube.Labels{LabelManagedBy: ManagedBy, LabelConfig: c.cfg.Name}) || !owned(secret.Meta, c.owner) {
		if err := takeIn(ctx, c.kube, c.owner, secret, labels); err != nil && !errors.Is(err, kube.ErrConflict) {
			return err
		}
	}
	if !complete(secret) {
		return fmt.Errorf("cert-manager has not put the controller's certificate in Secret %s yet", name)
	}
	issued := authority.Issued{Cert: secret.Data[KeyCert], Key: secret.Data[KeyKey], Authority: secret.Data[endpoint.KeyAuthorityCert]}
	if current, ok := c.keeper.Current(); ok && current.Equal(issued) {
		return nil
	}
	return c.keeper.Keep(issued)
}

// deleteCertificates deletes the Certificates of a cluster that is removed, before its Secrets, so cert-manager does not make them again.
func (c *Controller) deleteCertificates(ctx context.Context, name string) error {
	names := []string{ReplicaKeySecret(name)}
	for i := range housekeeping.Slots {
		names = append(names, HolderSecret(name, SlotHost(i)))
	}
	for i := range cluster.MaxReplicas {
		names = append(names, HolderSecret(name, ReplicaHost(i)))
	}
	for _, n := range names {
		have, err := c.kube.GetCertificate(ctx, n)
		switch {
		case errors.Is(err, kube.ErrNotFound):
			continue
		case err != nil:
			return fmt.Errorf("get certificate %s: %w", n, err)
		case have.Meta.Labels[LabelManagedBy] != ManagedBy || have.Meta.Labels[LabelCluster] != name:
			continue
		}
		if err := c.kube.DeleteCertificate(ctx, n); err != nil {
			return fmt.Errorf("delete certificate %s: %w", n, err)
		}
	}
	return nil
}
