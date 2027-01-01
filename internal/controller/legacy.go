package controller

import (
	"github.com/moyilmaz6/matriarch/config"
	"github.com/moyilmaz6/matriarch/internal/cluster"
)

// nameBirths gives a birth of v0.2.6 the name of its cluster, which it does not say; the mark it was claimed under tells it.
func nameBirths(u config.Config, births map[string]cluster.Identity, clusters map[int]objects) {
	highest := 1
	for n := range clusters {
		highest = max(highest, n)
	}
	for _, b := range births {
		if n, ok := number(u.Name, b.Name); ok {
			highest = max(highest, n)
		}
	}
	for n := 2; n <= highest+len(births); n++ {
		mark := foundingMark(u, n)
		if b, has := births[mark]; has && b.Name == "" {
			b.Name = config.ClusterName(u.Name, n)
			births[mark] = b
		}
	}
	for mark, b := range births {
		if b.Name == "" && !b.Empty() {
			b.Name = u.Name
			births[mark] = b
		}
	}
}
