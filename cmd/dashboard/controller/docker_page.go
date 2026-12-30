package controller

import (
	"github.com/nezhahq/nezha/model"
	"slices"
	"strconv"
	"sync"
	"time"
)

type pageKey struct {
	caller, owner, node uint64
	tab                 bool
}
type pageBase struct {
	view model.DockerInventory
	at   time.Time
}
type pageCache struct {
	mu    sync.Mutex
	items map[pageKey]pageBase
	rows  int
}

var pages = pageCache{items: map[pageKey]pageBase{}}

// Keep only the last page per authorized reader, sharing immutable strings.
// No per-stream history grows with event volume. Changed versions need a cached base.
func (p *pageCache) sync(k pageKey, v *model.DockerInventory, base string, now time.Time) {
	if len(v.Containers) > 512 {
		*v = model.DockerInventory{Status: "error"}
		return
	}
	p.mu.Lock()
	old, ok := p.items[k]
	// A fleet can exceed the page or row budget. After authorization, an
	// exact live version is sufficient for an unchanged admin response.
	// Do not displace another reader's base to cache unchanged rows.
	if !ok && !k.tab && base != "" && base == v.Version {
		p.mu.Unlock()
		v.Containers, v.Changes, v.Unchanged = nil, nil, true
		return
	}
	if ok {
		p.rows -= len(old.view.Containers)
		delete(p.items, k)
	}
	for len(p.items) >= 64 || p.rows+len(v.Containers) > 4096 {
		var victim pageKey
		var oldest time.Time
		for key, b := range p.items {
			if oldest.IsZero() || b.at.Before(oldest) {
				oldest = b.at
				victim = key
			}
		}
		p.rows -= len(p.items[victim].view.Containers)
		delete(p.items, victim)
	}
	p.items[k] = pageBase{*v, now}
	p.rows += len(v.Containers)
	p.mu.Unlock()
	if !ok || base == "" || old.view.Version != base || old.view.Session != v.Session || now.Sub(old.at) >= time.Minute {
		v.Containers = packPage(v.Containers)
		return
	}
	if v.Version == base {
		v.Containers = nil
		v.Changes = nil
		v.Unchanged = true
		return
	}
	v.Base = base
	seen := make(map[string]model.DockerContainer, len(old.view.Containers))
	for _, r := range old.view.Containers {
		seen[r.ID] = r
	}
	var upsert []model.DockerContainer
	for _, r := range v.Containers {
		before, exists := seen[r.ID]
		delete(seen, r.ID)
		if exists {
			if before == r {
				continue
			}
			before.Name, before.State, before.Health = r.Name, r.State, r.Health
			if before == r {
				if v.Edits == nil {
					v.Edits = map[string][3]string{}
				}
				v.Edits[r.ID] = [3]string{r.Name, r.State, r.Health}
				continue
			}
		}
		upsert = append(upsert, r)
	}
	for id := range seen {
		v.Removed = append(v.Removed, id)
	}
	v.Containers = packPage(upsert)
	// Changes are newest first. Keep a prefix of the old history as suffix.
	for n := min(len(old.view.Changes), len(v.Changes)); n > 0; n-- {
		split := len(v.Changes) - n
		if slices.Equal(old.view.Changes[:n], v.Changes[split:]) {
			v.Keep = n
			v.Changes = v.Changes[:split]
			break
		}
	}
}
func packPage(rows []model.DockerContainer) []model.DockerContainer {
	if len(rows) < 2 {
		return rows
	}
	seen := make(map[string]int, len(rows))
	var out []model.DockerContainer
	for i, r := range rows {
		if j, ok := seen[r.Image]; ok {
			if out == nil {
				out = slices.Clone(rows)
			}
			out[i].Image = "^" + strconv.Itoa(j)
		} else {
			seen[r.Image] = i
		}
	}
	if out != nil {
		return out
	}
	return rows
}

// Single-server and fleet responses share the same authorized projection.
func (p *pageCache) adminPage(k pageKey, v model.DockerInventory, admin, patch bool, base string, now time.Time) model.DockerInventory {
	if v.Status != "ready" || v.Version == "" {
		return model.DockerInventory{Status: v.Status, UpdatedAt: v.UpdatedAt, Polling: v.Polling}
	}
	v = adminProjection(v, admin)
	v.ServerTime = now.Unix()
	if patch {
		p.sync(k, &v, base, now)
	} else if base == v.Version {
		v.Containers, v.Changes, v.Unchanged = nil, nil, true
	}
	return v
}

// Run only after server authorization. A role change invalidates both
// version hints and patch bases, including after cache eviction.
func adminProjection(v model.DockerInventory, admin bool) model.DockerInventory {
	if admin || v.Status != "ready" {
		return v
	}
	if v.Version != "" {
		v.Version = "m-" + v.Version
	}
	v.Manage = false
	v.Session = "m-" + v.Session
	v.Containers = slices.Clone(v.Containers)
	for i := range v.Containers {
		r := &v.Containers[i]
		r.Network, r.Published = r.NetworkSummary()

	}
	return v
}
