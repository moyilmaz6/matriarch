package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/atomicfile"
	"github.com/moyilmaz6/matriarch/internal/cable"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

func (p *Postgres) ownLineage(ctx context.Context) (layout, walFiles, cluster.Lineage, error) {
	l, err := p.layout(ctx)
	if err != nil {
		return layout{}, walFiles{}, nil, err
	}
	files, err := p.listWAL(l.segment)
	if err != nil || len(files.segments) == 0 {
		return l, files, nil, err
	}
	_, lineage, err := p.ownTimeline(ctx, files, l)
	return l, files, lineage, err
}

func (p *Postgres) ownNumber(ctx context.Context) (walFiles, cluster.Term, error) {
	_, files, lineage, err := p.ownLineage(ctx)
	if err != nil {
		return walFiles{}, 0, err
	}
	if len(lineage) == 0 {
		return walFiles{}, 0, errors.New("no log files")
	}
	return files, lineage[len(lineage)-1].Number, nil
}

func (f walFiles) historyAbove(number cluster.Term) bool {
	for n := range f.histories {
		if cluster.Term(n) > number {
			return true
		}
	}
	return false
}

func (p *Postgres) keepLineage(size uint64, lineage cluster.Lineage) error {
	files, err := p.listWAL(size)
	if err != nil {
		return err
	}
	if len(files.segments) == 0 || len(lineage) == 0 {
		return nil
	}
	have := map[segment]bool{}
	for _, s := range files.segments {
		have[segment{timeline: s.timeline, number: s.number}] = true
	}
	removed := false
	for _, s := range files.segments {
		number := numberOf(lineage, size, s.number)
		if s.timeline == number || !have[segment{timeline: number, number: s.number}] {
			continue
		}
		for _, name := range []string{s.name, filepath.Join("archive_status", s.name+".done"), filepath.Join("archive_status", s.name+".ready")} {
			if err := os.Remove(p.path("pg_wal", name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		removed = true
		p.log.Info("removed a log file the lineage gives to another number", "file", s.name)
	}
	if !removed {
		return nil
	}
	if err := atomicfile.SyncDir(p.path("pg_wal", "archive_status")); err != nil {
		return err
	}
	return atomicfile.SyncDir(p.path("pg_wal"))
}

// source is where a start's log comes from: the folder at place, the disk's own when empty, up to history number target, the disk's own when zero.
type source struct {
	place  string
	target cluster.Term
}

// leaveHistories leaves, at every start, a file for every number on the lineage the disk starts on, the target's when it replays up to one, else its own, a placed copy's by its label: a stub for each number the lineage skips, and the history file of each real one, taken where it lacks one from the folder of s, else from the member it follows; one that neither gives is left out, said once and asked for again at the next start.
func (p *Postgres) leaveHistories(ctx context.Context, s source) error {
	l, files, lineage, err := p.ownLineage(ctx)
	if err != nil {
		return err
	}
	number := s.target
	if number == 0 && len(lineage) > 0 {
		number = lineage[len(lineage)-1].Number
	}
	if number == 0 {
		label, err := os.ReadFile(p.path("backup_label"))
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if number, err = startTimeline(label); err != nil {
			return err
		}
	}
	take := p.taking(ctx, s, number)
	if err := take(files, number); err != nil {
		return err
	}
	if files, err = p.listWAL(l.segment); err != nil {
		return err
	}
	if lineage, err = p.lineage(files, uint32(number)); err != nil {
		return err
	}
	if err := p.keepHistories(files, lineage); err != nil {
		return err
	}
	for _, f := range lineage[:len(lineage)-1] {
		if err := take(files, f.Number); err != nil {
			return err
		}
	}
	return atomicfile.SyncDir(p.path("pg_wal"))
}

// taking takes the history file of a number the disk lacks: from the folder of s, through the restore command as Postgres runs it, else over the replication connection from the member the disk follows; where it fetches from is found only once one is missing.
func (p *Postgres) taking(ctx context.Context, s source, highest cluster.Term) func(walFiles, cluster.Term) error {
	var fetch, member string
	found := false
	return func(files walFiles, number cluster.Term) error {
		if _, ok := files.histories[uint32(number)]; ok || number == 1 {
			return nil
		}
		if !found {
			found, member = true, p.followedConninfo()
			if p.cfg.FetchLog != "" {
				place, err := s.place, error(nil)
				if place == "" {
					place, err = p.cfg.Folder(ctx)
				}
				if err == nil {
					fetch, err = p.fetchLog(ctx, place, s.target != 0, highest)
				}
				if err != nil {
					return err
				}
			}
		}
		name := fmt.Sprintf("%08X.history", uint32(number))
		missing := p.restore(ctx, fetch, name)
		if missing == nil {
			delete(p.noHistory, number)
			p.log.Info("the disk took a history file of its lineage from the store", "history", name)
			return nil
		}
		if member != "" {
			fromMember := p.timelineHistory(ctx, member, number, name)
			if fromMember == nil {
				delete(p.noHistory, number)
				p.log.Info("the disk took a history file of its lineage from the member it follows", "history", name, "store", missing)
				return nil
			}
			missing = errors.Join(missing, fromMember)
		}
		if !p.noHistory[number] {
			p.log.Warn("the disk holds no history file of a number on its lineage; a standby on it cannot stream from this disk", "history", name, "err", missing)
			p.noHistory[number] = true
		}
		return nil
	}
}

func (p *Postgres) restore(ctx context.Context, fetch, name string) error {
	if fetch == "" {
		return errors.New("no command to fetch log with")
	}
	line := strings.NewReplacer("%f", name, "%p", filepath.Join("pg_wal", name), "%%", "%").Replace(fetch)
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", line)
	cmd.Dir = p.cfg.Data
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (p *Postgres) timelineHistory(ctx context.Context, conninfo string, number cluster.Term, name string) error {
	out, err := p.run(ctx, command{name: "psql", args: []string{"-X", "-A", "-t", "-z", "-d", conninfo + " replication='true'", "-c", fmt.Sprintf("TIMELINE_HISTORY %d", number)}})
	if err != nil {
		return err
	}
	file, content, ok := strings.Cut(out, "\x00")
	if !ok || file != name || content == "" {
		return fmt.Errorf("TIMELINE_HISTORY %d answered %q", number, out)
	}
	return p.put(content+"\n", "pg_wal", name)
}

// keepHistories leaves a stub for every term the lineage skips, so Postgres finds every history number up to the disk's own, here and on each disk that streams from it.
func (p *Postgres) keepHistories(files walFiles, lineage cluster.Lineage) error {
	logged := map[uint32]bool{}
	for _, s := range files.segments {
		logged[s.timeline] = true
	}
	top := lineage[len(lineage)-1].Number
	for number, name := range files.histories {
		switch {
		case cluster.Term(number) > top && !logged[number]:
			if err := os.Remove(p.path("pg_wal", name)); err != nil {
				return err
			}
			p.log.Info("removed a history above the lineage", "history", name)
		case lineage.Skips(cluster.Term(number)):
			b, err := os.ReadFile(p.path("pg_wal", name))
			if err != nil {
				return err
			}
			if bytes.Equal(b, []byte(cable.StubHistory)) {
				continue
			}
			if err := p.put(cable.StubHistory, "pg_wal", name); err != nil {
				return err
			}
			p.log.Info("the history of a skipped term became a stub", "history", name)
		}
	}
	for number := lineage[0].Number + 1; number < top; number++ {
		if _, ok := files.histories[uint32(number)]; ok || !lineage.Skips(number) {
			continue
		}
		if err := p.reserve(files, uint32(number)); err != nil {
			return err
		}
		p.log.Info("a skipped term the disk holds no history of is reserved by a stub", "history", number)
	}
	return nil
}

// Diverged is whether a history above the disk's own, fetched from the stream or the store, leaves the disk's history before end; a disk on it can never follow.
func (p *Postgres) Diverged(ctx context.Context, end cluster.Position) (bool, error) {
	_, files, lineage, err := p.ownLineage(ctx)
	if err != nil || len(lineage) == 0 {
		return false, err
	}
	own, top := lineage[len(lineage)-1].Number, uint32(0)
	for n := range files.histories {
		top = max(top, n)
	}
	if cluster.Term(top) <= own {
		return false, nil
	}
	ended, stub, err := p.historyOf(files.histories[top])
	if err != nil || stub {
		return false, err
	}
	i := slices.IndexFunc(ended, func(f cluster.Fork) bool { return f.Number == own })
	return i < 0 || end > ended[i].At, nil
}
