package postgres

import (
	"slices"
	"strings"
	"testing"
)

// parseConninfo reads a connection string as libpq does: keyword='value' pairs, a backslash taking the next character as it is, a later keyword over an earlier one.
func parseConninfo(t *testing.T, s string) map[string]string {
	t.Helper()
	pairs := map[string]string{}
	for s = strings.TrimSpace(s); s != ""; s = strings.TrimSpace(s) {
		key, rest, ok := strings.Cut(s, "='")
		if !ok {
			t.Fatalf("not a keyword and a quoted value: %q", s)
		}
		var value strings.Builder
		i := 0
		for ; i < len(rest) && rest[i] != '\''; i++ {
			if rest[i] == '\\' {
				i++
			}
			value.WriteByte(rest[i])
		}
		pairs[key], s = value.String(), rest[i+1:]
	}
	return pairs
}

// TestEverySessionIsMatriarchs guards that settings admin gives a database or a role never steer Matriarch's superuser session: every connection string, and so every psql command, names the database only as a value and carries search_path=pg_catalog,pg_temp and default_transaction_read_only=off.
func TestEverySessionIsMatriarchs(t *testing.T) {
	for _, database := range []string{"postgres", `admin's \ db`, "x' options='-c search_path=public"} {
		c := psql(database, "SELECT 1")
		i := slices.Index(c.args, "-d")
		if i < 0 || i+1 >= len(c.args) {
			t.Fatalf("%q: psql %v names no connection", database, c.args)
		}
		for _, s := range []string{c.args[i+1], connection("dbname", database)} {
			pairs := parseConninfo(t, s)
			options := strings.Fields(pairs["options"])
			if pairs["dbname"] != database || !slices.Contains(options, "search_path=pg_catalog,pg_temp") || !slices.Contains(options, "default_transaction_read_only=off") {
				t.Errorf("%q: the connection %s", database, s)
			}
		}
	}
}

// TestVerifierIterations guards that a stored verifier with another iteration count, which admin can set, is reset without running its count.
func TestVerifierIterations(t *testing.T) {
	verifier, err := newVerifier("secret")
	if err != nil {
		t.Fatal(err)
	}
	if !verifies(verifier, "secret") {
		t.Fatalf("%q does not verify its own password", verifier)
	}
	huge := strings.Replace(verifier, "$4096:", "$2147483647:", 1)
	if verifies(huge, "secret") {
		t.Fatalf("%q verifies", huge)
	}
}
