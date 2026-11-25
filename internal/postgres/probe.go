package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// Describe is what the image it runs in says of itself and of the names asked: its Postgres major, the settings without a dot that Postgres does not know, and the extensions it has no control file for.
func Describe(ctx context.Context, settings, extensions []string) (cluster.Probe, error) {
	bin, share, err := Programs(ctx)
	if err != nil {
		return cluster.Probe{}, err
	}
	probe := cluster.Probe{Unknown: []string{}, Missing: []string{}}
	if probe.Major, err = Major(ctx); err != nil {
		return cluster.Probe{}, err
	}
	known, err := knownSettings(ctx, filepath.Join(bin, "postgres"))
	if err != nil {
		return cluster.Probe{}, err
	}
	for _, name := range settings {
		if !strings.Contains(name, ".") && !known[name] {
			probe.Unknown = append(probe.Unknown, name)
		}
	}
	for _, name := range extensions {
		_, err := os.Stat(filepath.Join(share, "extension", name+".control"))
		switch {
		case os.IsNotExist(err):
			probe.Missing = append(probe.Missing, name)
		case err != nil:
			return cluster.Probe{}, err
		}
	}
	return probe, nil
}

// Major is the Postgres major of the image it runs in, as pg_config names it.
func Major(ctx context.Context) (int, error) {
	path, err := exec.LookPath("pg_config")
	if err != nil {
		return 0, err
	}
	version, err := pgConfig(ctx, path, "--version")
	if err != nil {
		return 0, err
	}
	return major(version)
}

// major reads the major from pg_config's version, like "PostgreSQL 19.0" or "PostgreSQL 19beta1".
func major(version string) (int, error) {
	fields := strings.Fields(version)
	if len(fields) < 2 {
		return 0, fmt.Errorf("pg_config --version answers %q, which names no version", version)
	}
	number := fields[1]
	if end := strings.IndexFunc(number, func(r rune) bool { return r < '0' || r > '9' }); end >= 0 {
		number = number[:end]
	}
	n, err := strconv.Atoi(number)
	if err != nil {
		return 0, fmt.Errorf("pg_config --version answers %q, which names no major", version)
	}
	return n, nil
}

// knownSettings is every name in the first column of postgres --describe-config.
func knownSettings(ctx context.Context, postgres string) (map[string]bool, error) {
	cmd := exec.CommandContext(ctx, postgres, "--describe-config")
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("postgres --describe-config: %w", err)
	}
	known := map[string]bool{}
	for line := range strings.Lines(string(out)) {
		if name, _, _ := strings.Cut(line, "\t"); strings.TrimSpace(name) != "" {
			known[strings.ToLower(strings.TrimSpace(name))] = true
		}
	}
	if len(known) == 0 {
		return nil, errors.New("postgres --describe-config names no setting")
	}
	return known, nil
}
