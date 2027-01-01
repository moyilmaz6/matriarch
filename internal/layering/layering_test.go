// Package layering tests which package may import which.
package layering

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/moyilmaz6/matriarch/"

var allowed = map[string][]string{
	"internal/cluster":      {},
	"internal/safety":       {"internal/cluster"},
	"internal/founding":     {"internal/cluster"},
	"internal/chain":        {"internal/cluster"},
	"internal/postgres":     {"internal/atomicfile", "internal/authority", "internal/cable", "internal/cluster", "internal/settings"},
	"internal/settings":     {"internal/authority", "internal/cluster"},
	"internal/peers":        {"internal/cluster"},
	"internal/disk":         {"internal/atomicfile", "internal/cluster"},
	"internal/door":         {},
	"internal/cable":        {"internal/atomicfile", "internal/cluster", "internal/s3", "internal/s3/s3test", "internal/seal"},
	"internal/place":        {"internal/chain", "internal/cluster", "internal/s3", "internal/s3/s3test", "internal/seal"},
	"internal/atomicfile":   {},
	"internal/s3":           {},
	"internal/s3/s3test":    {},
	"internal/seal":         {"internal/s3"},
	"internal/kube":         {"api/v1alpha1"},
	"internal/authority":    {"internal/cluster", "endpoint"},
	"internal/housekeeping": {"internal/cluster"},
	"config":                {"internal/cluster", "internal/settings"},
	"endpoint":              {},
	"status":                {},
	"api/v1alpha1":          {"config"},
	"internal/rendered":     {"config"},
	"internal/report":       {"config", "internal/cluster", "internal/founding", "status"},
	"internal/agent":        {"internal/cluster", "internal/safety"},
	"internal/member":       {"internal/agent", "internal/cluster", "internal/safety", "internal/founding"},
	"internal/replica":      {"internal/agent", "internal/cluster"},
	"internal/single":       {"internal/agent", "internal/cluster", "internal/founding", "internal/safety"},
	"internal/standin":      {"internal/cluster"},
	"internal/controller": {
		"internal/chain", "internal/cluster", "config", "internal/founding", "internal/report",
		"internal/housekeeping", "internal/kube", "internal/authority", "internal/settings",
		"internal/rendered", "endpoint", "status", "api/v1alpha1",
	},
	"internal/layering": {},
	"cmd/matriarch": {
		"internal/agent", "internal/authority", "internal/cable", "internal/cluster", "config", "endpoint", "internal/rendered", "internal/controller",
		"internal/disk", "internal/door", "internal/founding", "internal/kube", "internal/member", "internal/peers", "internal/place", "internal/postgres", "internal/replica", "internal/s3",
		"internal/s3/s3test", "internal/seal", "internal/single", "internal/standin",
	},
}

var pure = []string{"internal/cluster", "internal/safety", "internal/founding", "internal/chain", "internal/housekeeping", "endpoint"}

var impure = []string{"context", "io", "net", "os", "time", "syscall", "math/rand", "crypto/rand", "log"}

func TestLayering(t *testing.T) {
	for _, top := range []string{"internal", "cmd", "config", "endpoint", "status", "api"} {
		err := filepath.WalkDir(filepath.Join("..", "..", top), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			rel, err := filepath.Rel(filepath.Join("..", ".."), filepath.Dir(path))
			if err != nil {
				return err
			}
			check(t, path, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func check(t *testing.T, path, pkg string) {
	rule, known := allowed[pkg]
	if !known {
		t.Errorf("%s: package %s has no place in the dependency rule", path, pkg)
		return
	}
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range f.Imports {
		imp, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		if local, ours := strings.CutPrefix(imp, module); ours {
			if local != pkg && !slices.Contains(rule, local) {
				t.Errorf("%s: %s may not import %s", path, pkg, local)
			}
			continue
		}
		within := func(p string) bool { return imp == p || strings.HasPrefix(imp, p+"/") }
		if slices.Contains(pure, pkg) && slices.ContainsFunc(impure, within) {
			t.Errorf("%s: %s is pure and may not import %s", path, pkg, imp)
		}
	}
}
