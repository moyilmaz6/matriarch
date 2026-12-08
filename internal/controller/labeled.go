package controller

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/kube"
)

// labeled is Kubernetes as the controller of one config reaches it: every object it makes or changes carries the config's label, and every listing selects by it, so another config's objects are never its own. Every object but a disk is owned by the Postgres object, so Kubernetes deletes it with that object; disks are kept.
type labeled struct {
	Kubernetes
	config string
	owner  []kube.OwnerReference
}

func newLabeled(k Kubernetes, config string, owner kube.ObjectRef) labeled {
	l := labeled{Kubernetes: k, config: config}
	if owner.UID != "" {
		l.owner = []kube.OwnerReference{ownerReference(owner, true)}
	}
	return l
}

func ownerReference(owner kube.ObjectRef, controller bool) kube.OwnerReference {
	r := kube.OwnerReference{APIVersion: owner.APIVersion, Kind: owner.Kind, Name: owner.Name, UID: owner.UID}
	if controller {
		r.Controller = &controller
	}
	return r
}

// stale is whether r names an object of owner's group, kind and name that is not owner: one deleted and made again under another UID.
func stale(r kube.OwnerReference, owner kube.OwnerReference) bool {
	group := func(apiVersion string) string {
		g, _, _ := strings.Cut(apiVersion, "/")
		return g
	}
	return r.Kind == owner.Kind && r.Name == owner.Name && group(r.APIVersion) == group(owner.APIVersion) && r.UID != owner.UID
}

// owners is refs with owner in place of every stale reference to it, and every other owner kept; owner is the controller only while no other owner is.
func owners(refs []kube.OwnerReference, owner kube.OwnerReference) []kube.OwnerReference {
	kept := slices.DeleteFunc(slices.Clone(refs), func(r kube.OwnerReference) bool { return stale(r, owner) })
	if slices.ContainsFunc(kept, func(r kube.OwnerReference) bool { return r.UID == owner.UID }) {
		return kept
	}
	if slices.ContainsFunc(kept, func(r kube.OwnerReference) bool { return r.Controller != nil && *r.Controller }) {
		owner.Controller = nil
	}
	return append(kept, owner)
}

func (l labeled) label(labels kube.Labels) kube.Labels {
	labels = maps.Clone(labels)
	if labels == nil {
		labels = kube.Labels{}
	}
	labels[LabelConfig] = l.config
	return labels
}

// meta labels m and gives it the owner in place of a Postgres object of the same name deleted since; every other owner m names stays.
func (l labeled) meta(m kube.Meta) kube.Meta {
	m.Labels = l.label(m.Labels)
	if l.owner != nil {
		m.OwnerReferences = owners(m.OwnerReferences, l.owner[0])
	}
	return m
}

func (l labeled) disk(m kube.Meta) kube.Meta {
	m.Labels = l.label(m.Labels)
	return m
}

func (l labeled) ListPods(ctx context.Context, selector kube.Labels) ([]kube.Pod, error) {
	return l.Kubernetes.ListPods(ctx, l.label(selector))
}

func (l labeled) CreatePod(ctx context.Context, pod kube.Pod) error {
	pod.Meta = l.meta(pod.Meta)
	return l.Kubernetes.CreatePod(ctx, pod)
}

func (l labeled) UpdatePod(ctx context.Context, read, want kube.Meta) error {
	want.OwnerReferences = read.OwnerReferences
	return l.Kubernetes.UpdatePod(ctx, read, l.meta(want))
}

func (l labeled) ListClaims(ctx context.Context, selector kube.Labels) ([]kube.Claim, error) {
	return l.Kubernetes.ListClaims(ctx, l.label(selector))
}

// CreateClaim leaves a member's disk without an owner, so it outlives the Postgres object; a scratch proof's claim, which holds no member's data, goes with it.
func (l labeled) CreateClaim(ctx context.Context, claim kube.Claim) error {
	if claim.Meta.Labels[LabelComponent] == ComponentScratch {
		claim.Meta = l.meta(claim.Meta)
	} else {
		claim.Meta = l.disk(claim.Meta)
	}
	return l.Kubernetes.CreateClaim(ctx, claim)
}

func (l labeled) UpdateClaim(ctx context.Context, read, want kube.Meta) error {
	return l.Kubernetes.UpdateClaim(ctx, read, l.disk(want))
}

func (l labeled) ListServices(ctx context.Context, selector kube.Labels) ([]kube.Service, error) {
	return l.Kubernetes.ListServices(ctx, l.label(selector))
}

func (l labeled) CreateService(ctx context.Context, service kube.Service) error {
	service.Meta = l.meta(service.Meta)
	return l.Kubernetes.CreateService(ctx, service)
}

func (l labeled) UpdateService(ctx context.Context, service kube.Service) error {
	service.Meta = l.meta(service.Meta)
	return l.Kubernetes.UpdateService(ctx, service)
}

func (l labeled) ListSecrets(ctx context.Context, selector kube.Labels) ([]kube.Secret, error) {
	return l.Kubernetes.ListSecrets(ctx, l.label(selector))
}

func (l labeled) CreateSecret(ctx context.Context, secret kube.Secret) error {
	secret.Meta = l.meta(secret.Meta)
	return l.Kubernetes.CreateSecret(ctx, secret)
}

func (l labeled) UpdateSecret(ctx context.Context, secret kube.Secret) error {
	secret.Meta = l.meta(secret.Meta)
	return l.Kubernetes.UpdateSecret(ctx, secret)
}

func (l labeled) ListConfigMaps(ctx context.Context, selector kube.Labels) ([]kube.ConfigMap, error) {
	return l.Kubernetes.ListConfigMaps(ctx, l.label(selector))
}

func (l labeled) CreateConfigMap(ctx context.Context, configMap kube.ConfigMap) error {
	configMap.Meta = l.meta(configMap.Meta)
	return l.Kubernetes.CreateConfigMap(ctx, configMap)
}

func (l labeled) UpdateConfigMap(ctx context.Context, configMap kube.ConfigMap) error {
	configMap.Meta = l.meta(configMap.Meta)
	return l.Kubernetes.UpdateConfigMap(ctx, configMap)
}

func (l labeled) CreateBudget(ctx context.Context, budget kube.PodDisruptionBudget) error {
	budget.Meta = l.meta(budget.Meta)
	return l.Kubernetes.CreateBudget(ctx, budget)
}

func (l labeled) UpdateBudget(ctx context.Context, budget kube.PodDisruptionBudget) error {
	budget.Meta = l.meta(budget.Meta)
	return l.Kubernetes.UpdateBudget(ctx, budget)
}

func (l labeled) CreateCertificate(ctx context.Context, certificate kube.Certificate) error {
	return l.Kubernetes.CreateCertificate(ctx, l.certificate(certificate))
}

func (l labeled) UpdateCertificate(ctx context.Context, certificate kube.Certificate) error {
	return l.Kubernetes.UpdateCertificate(ctx, l.certificate(certificate))
}

// certificate labels the Certificate and the Secret cert-manager keeps for it, so the Secret is listed among the config's own.
func (l labeled) certificate(certificate kube.Certificate) kube.Certificate {
	certificate.Meta = l.meta(certificate.Meta)
	template := kube.SecretTemplate{}
	if certificate.Spec.SecretTemplate != nil {
		template = *certificate.Spec.SecretTemplate
	}
	template.Labels = l.label(template.Labels)
	certificate.Spec.SecretTemplate = &template
	return certificate
}
