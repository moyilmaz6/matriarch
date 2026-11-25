package settings

import (
	"strings"
	"testing"
)

// Matriarch's settings must never be overridden: every owned name, the prefix forms and the include directives are refused.
func TestRefuseMatriarchsNames(t *testing.T) {
	names := []string{"recovery_target_time", "recovery_target_lsn", "ssl_cert_file", "ssl_ciphers", "include", "include_if_exists", "include_dir"}
	for owned := range Owned {
		names = append(names, strings.TrimSuffix(owned, "*"))
	}
	for _, name := range names {
		if errs := Refuse(map[string]string{name: "x"}); len(errs) != 1 || !strings.Contains(errs[0].Error(), name+" is refused") {
			t.Errorf("%s: %v", name, errs)
		}
	}
}
