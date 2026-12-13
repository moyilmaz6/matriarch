package v1alpha1

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// SpecRefusal is a refusal of the config a spec renders, said in the spec's own field names.
func SpecRefusal(why string) string {
	return specFields.Replace(configName.ReplaceAllString(why, "${1}metadata.name is "))
}

var configName = regexp.MustCompile(`(?m)(^|invalid config: )name is `)

// specFields turns each config field into the spec's, the longer before the shorter that begins it.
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

// Declaration ends the bad day's question with the lines to put in the spec: the members lost and the folder to recover from, when there is one.
func Declaration(lost []string, folder string) string {
	quoted := make([]string, len(lost))
	for i, id := range lost {
		quoted[i] = strconv.Quote(id)
	}
	s := fmt.Sprintf(`To recover, put in the spec, naming only those gone for good: recover: {lost: [%s], by: "…"}`, strings.Join(quoted, ", "))
	if folder != "" {
		s += fmt.Sprintf(` and restore: {from: [%s]}`, strconv.Quote(folder))
	}
	return s
}
