package controller

import (
	"errors"
	"fmt"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/endpoint"
	"github.com/moyilmaz6/matriarch/internal/kube"
)

// ValidateHanded is what a config handed over needs on top of Validate.
func ValidateHanded(cfg config.Config) error {
	if cfg.New && len(cfg.Archive.RestoreFrom) > 0 && cfg.Endpoint != "" && cfg.Endpoint != cfg.Name {
		return fmt.Errorf("%w: a restore founds a new endpoint, its own name: it cannot serve the endpoint %s", config.ErrInvalid, cfg.Endpoint)
	}
	return nil
}

// Install is what install prints from the config file as written: the config, the controller and its namespace-only permissions. Nothing cluster-wide, no Namespace.
func Install(data []byte) (kube.List, error) {
	cfg, err := config.Parse(data)
	if err != nil {
		return kube.List{}, err
	}
	if err := errors.Join(ValidateHanded(cfg), cfg.ValidateKubernetes()); err != nil {
		return kube.List{}, err
	}
	name, ns := endpoint.ControllerName(cfg.Name), cfg.Kubernetes.Namespace
	labels := Selector(cfg.Name, ComponentController)
	labels[LabelManagedBy] = ManagedBy
	meta := func(n string) kube.Meta { return kube.Meta{Name: n, Namespace: ns, Labels: labels} }
	mode := SecretMode
	mounts := []kube.VolumeMount{{Name: "config", MountPath: ConfigDir, ReadOnly: true}}
	volumes := []kube.Volume{{Name: "config", ConfigMap: &kube.ConfigMapVolume{Name: endpoint.ConfigMap(cfg.Name)}}}
	if cfg.Archive.Credentials != "" {
		mounts = append(mounts, kube.VolumeMount{Name: "credentials", MountPath: CredentialsDir, ReadOnly: true})
		volumes = append(volumes, kube.Volume{Name: "credentials", Secret: &kube.SecretVolume{SecretName: cfg.Archive.Credentials, DefaultMode: &mode}})
	}
	keyMounts, keyVolumes, keyFlags := sealing(cfg)
	mounts, volumes = append(mounts, keyMounts...), append(volumes, keyVolumes...)
	return kube.List{
		TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "List"},
		Items: []any{
			kube.ConfigMap{TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, Meta: meta(endpoint.ConfigMap(cfg.Name)), Data: map[string]string{KeyConfig: string(data)}},
			kube.ServiceAccount{TypeMeta: kube.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, Meta: meta(name)},
			kube.Role{
				TypeMeta: kube.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"}, Meta: meta(name),
				Rules: []kube.Rule{
					{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get", "list", "create", "delete", "patch"}},
					{APIGroups: []string{""}, Resources: []string{"persistentvolumeclaims"}, Verbs: []string{"get", "list", "create", "patch", "delete"}},
					{APIGroups: []string{""}, Resources: []string{"services"}, Verbs: []string{"get", "list", "create", "update", "delete"}},
					{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "list", "create", "update", "delete"}},
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "create", "update", "delete"}},
					{APIGroups: []string{""}, Resources: []string{"events"}, Verbs: []string{"create"}},
					{APIGroups: []string{"policy"}, Resources: []string{"poddisruptionbudgets"}, Verbs: []string{"get", "create", "update", "delete"}},
				},
			},
			kube.RoleBinding{
				TypeMeta: kube.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"}, Meta: meta(name),
				RoleRef:  kube.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: name},
				Subjects: []kube.Subject{{Kind: "ServiceAccount", Name: name, Namespace: ns}},
			},
			kube.Deployment{
				TypeMeta: kube.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, Meta: meta(name),
				Spec: kube.DeploymentSpec{
					Replicas: 1, Strategy: kube.Strategy{Type: "Recreate"},
					Selector: kube.LabelSelector{MatchLabels: Selector(cfg.Name, ComponentController)},
					Template: kube.PodTemplate{
						Meta: kube.Meta{Labels: labels},
						Spec: kube.PodSpec{
							ServiceAccountName: name,
							SecurityContext:    restricted(ControllerUID),
							Containers: []kube.Container{{
								Name: "controller", Image: cfg.Kubernetes.Image,
								Command:         append([]string{ImageBinary, CommandController, flag(FlagConfig), ConfigFile}, keyFlags...),
								Ports:           []kube.Port{{Name: "metrics", ContainerPort: endpoint.MetricsPort}},
								VolumeMounts:    mounts,
								Resources:       fixed("250m", "256Mi"),
								SecurityContext: unprivileged(),
							}},
							Volumes: volumes,
						},
					},
				},
			},
		},
	}, nil
}
