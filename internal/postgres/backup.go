package postgres

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// backup is the session that holds Postgres in backup mode, from BeginBackup to EndBackup.
type backup struct {
	mu      sync.Mutex
	session *session
}

const backupLabel = "matriarch"

// BeginBackup puts Postgres in backup mode on its own session, ending any backup that session held before; it refuses a disk without data checksums with cable.ErrNoChecksums.
func (p *Postgres) BeginBackup(ctx context.Context) (cable.Backup, error) {
	start, err := p.beginBackup(ctx)
	if err != nil {
		return cable.Backup{}, wrap("begin backup", err)
	}
	return start, nil
}

func (p *Postgres) beginBackup(ctx context.Context) (cable.Backup, error) {
	p.backup.mu.Lock()
	defer p.backup.mu.Unlock()
	if p.backup.session != nil {
		p.backup.session.close()
		p.backup.session = nil
	}
	fields, err := p.controlData(ctx)
	if err != nil {
		return cable.Backup{}, err
	}
	if version := fields["Data page checksum version"]; version == "" || version == "0" {
		return cable.Backup{}, cable.ErrNoChecksums
	}
	system, err := strconv.ParseUint(fields["Database system identifier"], 10, 64)
	if err != nil {
		return cable.Backup{}, fmt.Errorf("pg_controldata: system identifier: %w", err)
	}
	s, err := p.openSession()
	if err != nil {
		return cable.Backup{}, err
	}
	out, err := s.query(ctx, fmt.Sprintf("SELECT pg_backup_start('%s', fast => true);", backupLabel))
	if err != nil {
		s.close()
		return cable.Backup{}, err
	}
	start, err := cluster.ParsePosition(strings.TrimSpace(out))
	if err != nil {
		s.close()
		return cable.Backup{}, fmt.Errorf("pg_backup_start answered %q", out)
	}
	p.backup.session = s
	return cable.Backup{Start: start, System: system}, nil
}

const backupStopSQL = `SELECT lsn, translate(encode(convert_to(labelfile, 'UTF8'), 'base64'), E'\n', '')
FROM pg_backup_stop(wait_for_archive => false);`

// EndBackup ends the backup BeginBackup began, on the same session, and closes that session.
func (p *Postgres) EndBackup(ctx context.Context) (cable.BackupEnd, error) {
	end, err := p.endBackup(ctx)
	if err != nil {
		return cable.BackupEnd{}, wrap("end backup", err)
	}
	return end, nil
}

func (p *Postgres) endBackup(ctx context.Context) (cable.BackupEnd, error) {
	p.backup.mu.Lock()
	defer p.backup.mu.Unlock()
	s := p.backup.session
	if s == nil {
		return cable.BackupEnd{}, errors.New("no backup in progress")
	}
	p.backup.session = nil
	defer s.close()
	out, err := s.query(ctx, backupStopSQL)
	if err != nil {
		return cable.BackupEnd{}, err
	}
	fields := strings.Split(out, "|")
	if len(fields) != 2 {
		return cable.BackupEnd{}, fmt.Errorf("pg_backup_stop answered %q", out)
	}
	end, err := cluster.ParsePosition(fields[0])
	if err != nil {
		return cable.BackupEnd{}, fmt.Errorf("pg_backup_stop: %w", err)
	}
	label, err := base64.StdEncoding.DecodeString(fields[1])
	if err != nil {
		return cable.BackupEnd{}, fmt.Errorf("pg_backup_stop: label: %w", err)
	}
	term, err := startTimeline(label)
	if err != nil {
		return cable.BackupEnd{}, fmt.Errorf("pg_backup_stop: label: %w", err)
	}
	return cable.BackupEnd{Term: term, End: end, Label: label}, nil
}

// startTimeline is the history number a backup started on, as its label says it.
func startTimeline(label []byte) (cluster.Term, error) {
	for line := range strings.Lines(string(label)) {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), "START TIMELINE: "); ok {
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n == 0 {
				return 0, fmt.Errorf("START TIMELINE %q", value)
			}
			return cluster.Term(n), nil
		}
	}
	return 0, errors.New("no START TIMELINE")
}
