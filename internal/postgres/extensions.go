package postgres

import (
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
)

func (p *Postgres) extensionPath() string {
	if p.cfg.Run == "" {
		return ""
	}
	return p.cfg.Run + ":$system"
}

func (p *Postgres) keepExtensions() error {
	if p.cfg.Run == "" || p.cfg.Extensions == nil {
		return nil
	}
	dir := filepath.Join(p.cfg.Run, "extension")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	listed := p.cfg.Extensions()
	var kept []string
	for _, name := range listed {
		file := name + ".control"
		image, err := os.ReadFile(filepath.Join(p.cfg.Share, "extension", file))
		if os.IsNotExist(err) {
			if !p.lacking[name] {
				p.log.Warn("the image has no control file of a listed extension; Postgres starts without it", "extension", name)
				p.lacking[name] = true
			}
			continue
		}
		if err != nil {
			return err
		}
		delete(p.lacking, name)
		kept = append(kept, file)
		want := trusted(string(image), p.cfg.Share)
		if have, err := os.ReadFile(filepath.Join(dir, file)); err == nil && string(have) == want {
			continue
		}
		if err := atomicfile.Write(filepath.Join(dir, file), strings.NewReader(want), 0o600); err != nil {
			return err
		}
	}
	for name := range p.lacking {
		if !slices.Contains(listed, name) {
			delete(p.lacking, name)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !slices.Contains(kept, e.Name()) {
			if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func trusted(control, share string) string {
	scripts := filepath.Join(share, "extension")
	var lines []string
	for line := range strings.Lines(control) {
		name, value, _ := strings.Cut(line, "=")
		switch strings.TrimSpace(name) {
		case "trusted":
			continue
		case "directory":
			if dir := strings.Trim(strings.TrimSpace(value), "'"); filepath.IsAbs(dir) {
				scripts = dir
			} else if dir != "" {
				scripts = filepath.Join(share, dir)
			}
			continue
		}
		lines = append(lines, strings.TrimSuffix(line, "\n"))
	}
	return strings.Join(append(lines, "trusted = true", "directory = "+quote(scripts)), "\n") + "\n"
}
