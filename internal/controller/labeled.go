package controller

import (
	"context"
	"maps"

	"github.com/moyilmaz6/matriarch/internal/kube"
)

// labeled is Kubernetes as the controller of one config reaches it: every object it makes or changes carries the config's label, and every listing selects by it, so another config's objects are never its own.
type labeled struct {
	Kubernetes
	config string
}

func (l labeled) label(labels kube.Labels) kube.Labels {
	labels = maps.Clone(labels)
	if labels == nil {
		labels = kube.Labels{}
	}
	labels[LabelConfig] = l.config
	return labels
}

func (l labeled) meta(m kube.Meta) kube.Meta {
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
	return l.Kubernetes.UpdatePod(ctx, read, l.meta(want))
}

func (l labeled) ListClaims(ctx context.Context, selector kube.Labels) ([]kube.Claim, error) {
	return l.Kubernetes.ListClaims(ctx, l.label(selector))
}

func (l labeled) CreateClaim(ctx context.Context, claim kube.Claim) error {
	claim.Meta = l.meta(claim.Meta)
	return l.Kubernetes.CreateClaim(ctx, claim)
}

func (l labeled) UpdateClaim(ctx context.Context, read, want kube.Meta) error {
	return l.Kubernetes.UpdateClaim(ctx, read, l.meta(want))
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
