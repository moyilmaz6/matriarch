package v1alpha1

import (
	"regexp"
	"strings"
)

// SpecRefusal says a config refusal in the spec's own field names.
func SpecRefusal(why string) string {
	return specFields.Replace(configName.ReplaceAllString(why, "${1}metadata.name is "))
}

var configName = regexp.MustCompile(`(?m)(^|invalid config: )name is `)

// Longer names come before the shorter ones that begin them.
var specFields = strings.NewReplacer(
	"invalid config", "invalid spec",
	"it needs new and archive.restoreFrom", "it needs restore.from",
	"archive.restoreFrom", "restore.from",
	"archive.restoreUntil", "restore.until",
	"archive.store", "backup.store",
	"archive.credentials", "backup.credentials",
	"archive.key", "backup.key",
	"archive.authority", "backup.authority",
	"archive.copyEvery", "backup.copyEvery",
	"archive.keep", "backup.keep",
	"archive.hold", "backup.hold",
	"postgres.storageClass", "storageClass",
	"postgres.storage", "storage",
	"postgres.image", "image",
	"postgres.cpu", "cpu",
	"postgres.memory", "memory",
	"postgres.settings", "settings",
	"postgres.extensions", "extensions",
	"app.passwordSecret", "password",
	"certificates.issuer", "issuer",
	"kubernetes.namespace", "metadata.namespace",
	"kubernetes.spreadOver", "spreadOver",
	"kubernetes.serviceAccountName", "serviceAccountName",
	"kubernetes.image", "the operator's -image",
)
