package postgres

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Programs finds where the running image keeps Postgres's programs and its share directory, through pg_config on PATH.
func Programs(ctx context.Context) (bin, share string, err error) {
	path, err := exec.LookPath("pg_config")
	if err != nil {
		return "", "", errors.New("pg_config is not on PATH: Matriarch runs inside a Postgres image")
	}
	bin, err = pgConfig(ctx, path, "--bindir")
	if err != nil {
		return "", "", err
	}
	share, err = pgConfig(ctx, path, "--sharedir")
	if err != nil {
		return "", "", err
	}
	return bin, share, nil
}

func pgConfig(ctx context.Context, path, flag string) (string, error) {
	out, err := exec.CommandContext(ctx, path, flag).Output()
	if err != nil {
		return "", fmt.Errorf("pg_config %s: %w", flag, err)
	}
	value := strings.TrimSpace(string(out))
	if value == "" {
		return "", fmt.Errorf("pg_config %s answers nothing", flag)
	}
	return value, nil
}
