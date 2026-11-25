package postgres

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// SetCommitRule returns, for a running Postgres, once a fresh session reads the new rule back; commits that start after that are under it.
func (p *Postgres) SetCommitRule(ctx context.Context, rule cluster.CommitRule) error {
	if rule.Members.Size() == 0 {
		return fmt.Errorf("set commit rule: no members")
	}
	value := formatRule(rule)
	if err := p.setting(ruleFile, "synchronous_standby_names", value); err != nil {
		return fmt.Errorf("set commit rule: %w", err)
	}
	up, err := p.running(ctx)
	if err != nil || !up {
		return wrap("set commit rule", err)
	}
	return wrap("set commit rule", p.applied(ctx, "synchronous_standby_names", value, false))
}

// SetStoreRule makes the stand-in the only synchronous standby, so a commit returns only once the store holds its log; for a running Postgres it returns once a fresh session reads the rule back.
func (p *Postgres) SetStoreRule(ctx context.Context) error {
	if err := p.setting(ruleFile, "synchronous_standby_names", cluster.StoreStandby); err != nil {
		return fmt.Errorf("set the store rule: %w", err)
	}
	up, err := p.running(ctx)
	if err != nil || !up {
		return wrap("set the store rule", err)
	}
	return wrap("set the store rule", p.applied(ctx, "synchronous_standby_names", cluster.StoreStandby, false))
}

func formatRule(rule cluster.CommitRule) string {
	names := make([]string, 0, rule.Members.Size())
	for _, m := range rule.Members.Members() {
		names = append(names, `"`+strings.ReplaceAll(string(m), `"`, `""`)+`"`)
	}
	return fmt.Sprintf("ANY %d (%s)", rule.Confirmations(), strings.Join(names, ", "))
}

var (
	ruleShape = regexp.MustCompile(`^ANY (\d+) \((.*)\)$`)
	ruleName  = regexp.MustCompile(`"((?:[^"]|"")*)"`)
)

func (p *Postgres) parseRule(setting string) cluster.CommitRule {
	m := ruleShape.FindStringSubmatch(setting)
	if m == nil {
		return cluster.CommitRule{}
	}
	var members []cluster.MemberID
	for _, n := range ruleName.FindAllStringSubmatch(m[2], -1) {
		members = append(members, cluster.MemberID(strings.ReplaceAll(n[1], `""`, `"`)))
	}
	membership, err := cluster.NewMembership(members...)
	if err != nil {
		return cluster.CommitRule{}
	}
	rule := cluster.CommitRule{Primary: p.cfg.Member, Members: membership}
	if k, _ := strconv.Atoi(m[1]); k != rule.Confirmations() {
		return cluster.CommitRule{}
	}
	return rule
}
