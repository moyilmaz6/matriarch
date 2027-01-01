package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
	"github.com/moyilmaz6/matriarch/internal/housekeeping"
	"github.com/moyilmaz6/matriarch/internal/kube"
	"github.com/moyilmaz6/matriarch/internal/settings"
)

type probes struct {
	mu      sync.Mutex
	answers map[string]cluster.Probe
	majors  map[string]int
	failed  map[string]string
}

func (p *probes) major(image string) (int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	major, ok := p.majors[image]
	return major, ok
}

func (c *Cluster) major() int {
	major, _ := c.probes.major(c.seen.cfg.Postgres.Image)
	return major
}

type imageCheck struct {
	cluster  string
	image    string
	major    int
	answer   *cluster.Probe
	failed   string
	unplaced string
}

func probeHash(cfg config.Config) string {
	return settings.Hash(map[string]string{"image": cfg.Postgres.Image, "settings": settings.Hash(cfg.Postgres.Settings), "extensions": strings.Join(cfg.Postgres.Extensions, ",")})
}

var startingReasons = []string{"ContainerCreating", "PodInitializing"}

func (c *Cluster) observeProbe(ctx context.Context, k *housekeeping.Knowledge, cfg config.Config) error {
	pods, err := c.kube.ListPods(ctx, Selector(c.cfg.Name, ComponentProbe))
	if err != nil {
		return fmt.Errorf("list probe pods: %w", err)
	}
	p := c.probes
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.answers == nil {
		p.answers, p.majors, p.failed = map[string]cluster.Probe{}, map[string]int{}, map[string]string{}
	}
	wanted := []config.Config{cfg}
	if next := c.part.next; next != nil && probeHash(next.Config) != probeHash(cfg) {
		wanted = append(wanted, next.Config)
	}
	asked := map[string]config.Config{}
	for _, w := range wanted {
		asked[ProbePodName(c.cfg.Name, probeHash(w))] = w
	}
	hash := probeHash(cfg)
	check := imageCheck{cluster: c.cfg.Name, image: cfg.Postgres.Image, major: c.part.major}
	exists := map[string]bool{}
	c.seen.probes = map[string]kube.Pod{}
	for _, pod := range pods {
		exists[pod.Meta.Name] = true
		if pod.Meta.DeletionTimestamp != "" {
			continue
		}
		if w, ok := asked[pod.Meta.Name]; ok && pod.Meta.Annotations[AnnotationProbe] == probeHash(w) {
			if h := probeHash(w); !p.known(h) {
				answer, failed := podAnswer[cluster.Probe](pod, ComponentProbe)
				switch {
				case answer != nil:
					p.answers[h], p.majors[w.Postgres.Image] = *answer, answer.Major
					delete(p.failed, h)
				case failed != "":
					p.failed[h] = failed
				default:
					if h == hash {
						check.unplaced = unplaced(pod)
					}
					continue
				}
			}
		}
		c.seen.probes[pod.Meta.Name] = pod
		k.Probe.Delete = append(k.Probe.Delete, pod.Meta.Name)
	}
	for _, w := range wanted {
		if name := ProbePodName(c.cfg.Name, probeHash(w)); !p.known(probeHash(w)) {
			k.Probe.Wanted, k.Probe.Exists, c.seen.probe = true, exists[name], w
			break
		}
	}
	if answer, known := p.answers[hash]; known {
		check.answer = &answer
	}
	check.failed = p.failed[hash]
	c.seen.image = check
	return nil
}

func (p *probes) check(cfg config.Config) imageCheck {
	p.mu.Lock()
	defer p.mu.Unlock()
	hash := probeHash(cfg)
	check := imageCheck{image: cfg.Postgres.Image, failed: p.failed[hash]}
	if answer, ok := p.answers[hash]; ok {
		check.answer = &answer
	}
	return check
}

func (p *probes) known(hash string) bool {
	_, ok := p.answers[hash]
	return ok
}

func podAnswer[T any](pod kube.Pod, container string) (*T, string) {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != container {
			continue
		}
		if w := status.State.Waiting; w != nil && !slices.Contains(startingReasons, w.Reason) {
			return nil, strings.TrimSuffix(w.Reason+": "+w.Message, ": ")
		}
		if ended := status.State.Terminated; ended != nil {
			message := strings.TrimSpace(ended.Message)
			if ended.ExitCode != 0 {
				return nil, strings.TrimSuffix(fmt.Sprintf("it exited with code %d: %s", ended.ExitCode, strings.TrimSpace(ended.Reason+" "+message)), ": ")
			}
			var answer T
			if err := json.Unmarshal([]byte(message), &answer); err != nil {
				return nil, fmt.Sprintf("its answer cannot be read: %v", err)
			}
			return &answer, ""
		}
	}
	if pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded" {
		return nil, cmp.Or(strings.TrimSuffix(pod.Status.Reason+": "+pod.Status.Message, ": "), "the pod ended without an answer")
	}
	return nil, ""
}

func (i imageCheck) refuses() error {
	switch {
	case i.answer == nil:
		return fmt.Errorf("the image %s is being checked", i.image)
	case len(i.answer.Unknown) > 0 || len(i.answer.Missing) > 0:
		return fmt.Errorf("the image %s does not fit the config", i.image)
	case i.major > 0 && i.answer.Major != i.major:
		return fmt.Errorf("the image %s is Postgres %d, and the cluster's claim is Postgres %d", i.image, i.answer.Major, i.major)
	}
	return nil
}

func ofMajor(image string, major int) string {
	image, _, _ = strings.Cut(image, "@")
	if at := strings.LastIndex(image, ":"); at > strings.LastIndex(image, "/") {
		image = image[:at]
	}
	return fmt.Sprintf("%s:%d", image, major)
}

func (i imageCheck) asks() []string {
	if i.answer == nil {
		if i.failed == "" {
			return nil
		}
		return []string{fmt.Sprintf("The probe of the image %s failed: %s. It runs again; fix postgres.image if it cannot run.", i.image, i.failed)}
	}
	var asks []string
	if i.major > 0 && i.answer.Major != i.major {
		ask := fmt.Sprintf("The database %s is Postgres %d, and image %s is Postgres %d. Nothing in Kubernetes or in the storage says which image it ran. Put this line in the file: image: %s.", i.cluster, i.major, i.image, i.answer.Major, ofMajor(i.image, i.major))
		if i.major < i.answer.Major {
			ask += fmt.Sprintf(" Once it is healthy, put image: %s back, and the upgrade starts again.", i.image)
		}
		asks = append(asks, ask)
	}
	if unknown := i.answer.Unknown; len(unknown) > 0 {
		asks = append(asks, fmt.Sprintf("The image %s does not know the settings %s. Take them out of postgres.settings.", i.image, strings.Join(unknown, ", ")))
	}
	if missing := i.answer.Missing; len(missing) > 0 {
		asks = append(asks, fmt.Sprintf("The image %s has no extension %s. Take them out of postgres.extensions, or use an image that has them.", i.image, strings.Join(missing, ", ")))
	}
	return asks
}
