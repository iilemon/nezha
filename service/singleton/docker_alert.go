package singleton

import (
	"context"
	"fmt"
	"github.com/nezhahq/nezha/model"
	"log"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type dockerWatchKey struct {
	rule *model.AlertRule
	name string
}
type dockerWatch struct {
	epoch, loss                  uint64
	id, session                  string
	since, last, coverage, retry time.Time
	backoff                      time.Duration
	active                       bool
	receipts                     map[uint64]time.Time
	partial                      bool
	incident                     uint64
	cancel                       context.CancelFunc
	result                       chan bool
	sending                      bool
}
type dockerMonitor struct {
	watches     map[dockerWatchKey]*dockerWatch
	slots       chan struct{}
	serial      uint64
	nextWarning time.Time
}

const dockerWatchLimit = 4096

type dockerCoverage struct {
	limited, skipped int
}

var dockerBusy, dockerWatching atomic.Bool
var dockerAlerts dockerMonitor

// Share the native cadence. No worker or queue when there are no rules.
// Take only immutable rule references, never hold host locks across scans or HTTP.
func scheduleDockerAlerts() {
	if Conf == nil || !dockerBusy.CompareAndSwap(false, true) {
		return
	}
	var rules []*model.AlertRule
	AlertsLock.RLock()
	for _, r := range Alerts {
		if r != nil && r.Enabled() && r.DockerTarget() != 0 {
			rules = append(rules, r)
		}
	}
	AlertsLock.RUnlock()
	if len(rules) == 0 && !dockerWatching.Load() {
		dockerBusy.Store(false)
		return
	}
	go func() {
		defer dockerBusy.Store(false)
		dockerAlerts.tick(rules, time.Now())
		dockerWatching.Store(len(dockerAlerts.watches) > 0)
	}()
}

func dockerObservation(s *model.Server, now time.Time) model.DockerInventory {
	rt := s.RuntimeSnapshot()
	age := now.Sub(rt.LastActive)
	if !rt.Reporting || rt.State == nil || age < 0 || age > model.AlertSampleMaxAge {
		return model.DockerInventory{}
	}
	return s.DockerInventory(now)
}

func matchesContainer(p *model.DockerCondition, r model.DockerContainer) bool {
	return (p.Name == "" || p.Name == r.Name) && (p.Image == "" || p.Image == r.Image)
}

func (m *dockerMonitor) tick(rules []*model.AlertRule, now time.Time) dockerCoverage {
	var coverage dockerCoverage
	if m.watches == nil {
		m.watches = make(map[dockerWatchKey]*dockerWatch)
		m.slots = make(chan struct{}, 4)
	}
	byRule := make(map[*model.AlertRule]map[string]*dockerWatch, len(rules))
	for _, a := range rules {
		byRule[a] = nil
	}
	for k, w := range m.watches {
		if _, ok := byRule[k.rule]; !ok {
			if w.cancel != nil {
				w.cancel()
			}
			delete(m.watches, k)
			continue
		}
		if byRule[k.rule] == nil {
			byRule[k.rule] = map[string]*dockerWatch{}
		}
		byRule[k.rule][k.name] = w
	}
	// Only budget when the remaining slots could actually be exhausted.
	// Satisfy small demands first, without evicting existing incidents.
	var quotas map[*model.AlertRule]int
	observedAt := time.Now()
	free := dockerWatchLimit - len(m.watches)
	if len(rules)*512 > free {
		quotas = make(map[*model.AlertRule]int, len(rules))
		order := slices.Clone(rules)
		for _, a := range order {
			s, ok := ServerShared.Get(a.DockerTarget())
			if !ok || s == nil || !userIsAdmin(a.UserID) {
				continue
			}
			p := a.Rules[0].Docker
			if p.Kind == "engine" {
				if byRule[a][""] == nil {
					quotas[a] = 1
				}
			} else if v := dockerObservation(s, observedAt); v.Status == "ready" {
				for _, r := range v.Containers {
					if byRule[a][r.Name] == nil && matchesContainer(p, r) {
						quotas[a]++
					}
				}
			}
		}
		slices.SortStableFunc(order, func(a, b *model.AlertRule) int { return quotas[a] - quotas[b] })
		for i, a := range order {
			remaining := len(order) - i
			quotas[a] = min(quotas[a], (free+remaining-1)/remaining)
			free -= quotas[a]
		}
	}
	for _, a := range rules {
		p := a.Rules[0].Docker
		sid := a.DockerTarget()
		server, ok := ServerShared.Get(sid)
		if !ok || server == nil || !userIsAdmin(a.UserID) {
			continue
		}
		v := dockerObservation(server, observedAt)
		pending := byRule[a]
		used := len(pending)
		limit := dockerWatchLimit
		if quotas != nil {
			limit = used + quotas[a]
		}
		skipped := 0
		visit := func(name string, r model.DockerContainer) {
			k := dockerWatchKey{a, name}
			w := m.watches[k]
			if w == nil {
				if used >= limit || len(m.watches) >= dockerWatchLimit {
					skipped++
					return
				}
				used++
				w = &dockerWatch{}
				m.watches[k] = w
			}
			delete(pending, name)
			if paused, deleted := pausedDocker(sid, name, now); name != "" && paused {
				if w.cancel != nil {
					w.cancel()
				}
				if deleted {
					delete(m.watches, k)
				} else {
					w.last = now
					w.since = time.Time{}
					w.coverage = time.Time{}
				}
				return
			}
			known, bad := w.observe(a.Rules[0], v, r, now)
			m.transition(k, w, server, known, bad, now)
		}
		if p.Kind == "engine" {
			visit("", model.DockerContainer{})
		} else if v.Status == "ready" {
			for _, r := range v.Containers {
				if matchesContainer(p, r) {
					visit(r.Name, r)
				}
			}
		}
		for name, w := range pending {
			if v.Status == "ready" && p.Kind != "missing" && !w.active && !w.partial && w.cancel == nil {
				continue
			}
			visit(name, model.DockerContainer{})
		}
		if skipped > 0 {
			coverage.skipped += skipped
			coverage.limited++
			if !now.Before(m.nextWarning) && coverage.limited <= 8 {
				log.Printf("NEZHA>> Docker alert coverage limited: rule=%d server=%d tracked=%d skipped=%d", a.ID, sid, used, skipped)
			}
		}
	}
	for k, w := range m.watches {
		if !w.last.Equal(now) {
			if w.cancel != nil {
				w.cancel()
			}
			delete(m.watches, k)
		}
	}
	if coverage.skipped > 0 && !now.Before(m.nextWarning) {
		log.Printf("NEZHA>> Docker alert coverage incomplete: tracked=%d limit=%d affected_rules=%d skipped=%d", len(m.watches), dockerWatchLimit, coverage.limited, coverage.skipped)
		m.nextWarning = now.Add(time.Minute)
	} else if coverage.skipped == 0 && !m.nextWarning.IsZero() {
		log.Printf("NEZHA>> Docker alert capacity available: tracked=%d limit=%d", len(m.watches), dockerWatchLimit)
		m.nextWarning = time.Time{}
	}
	return coverage
}

// Unknown resets continuity without resolving an incident. Disappearance is
// measured only after a positive match, and only against complete inventories.
func (w *dockerWatch) observe(rule *model.Rule, v model.DockerInventory, r model.DockerContainer, now time.Time) (bool, bool) {
	p := rule.Docker
	ready := v.Status == "ready"
	gap := w.session != v.Session || now.Before(w.last) || now.Sub(w.last) > 2*model.AlertSampleInterval
	if w.epoch != v.EventEpoch || w.loss != v.EventLoss {
		w.coverage = time.Time{}
		w.epoch = v.EventEpoch
		w.loss = v.EventLoss
	}
	w.last, w.session = now, v.Session
	if r.ID != "" && w.id != r.ID {
		gap = true
		w.id = r.ID
	}
	if gap {
		w.since = time.Time{}
		w.coverage = time.Time{}
	}
	known, bad := false, false
	if p.Kind == "engine" {
		bad = v.Status == "error" && v.EngineDown
		known = ready || bad
	} else if ready {
		running := r.State == "running"
		switch p.Kind {
		case "missing":
			known = w.id != ""
			bad = r.ID == ""
		case "stopped":
			bad = r.Crash && (r.State == "dead" || r.State == "exited")
			known = running || bad
		case "unhealthy":
			known = running && (r.Health == "healthy" || r.Health == "unhealthy")
			bad = r.Health == "unhealthy"
		case "restart":
			if v.EventEpoch != 0 && !v.Polling && (running || r.State == "restarting" || r.State == "exited") {
				if w.coverage.IsZero() {
					w.coverage = now
				}
				count, ok := restartCount(r.Restarts, now.Unix(), int64(rule.Duration))
				if ok {
					bad = count >= p.Count
					known = bad || running && now.Sub(w.coverage) >= time.Duration(rule.Duration)*time.Second
				} else {
					w.coverage = time.Time{}
				}
			} else {
				w.coverage = time.Time{}
			}
		}
	} else {
		w.coverage = time.Time{}
	}
	if !known || !bad {
		w.since = time.Time{}
		return known, false
	}
	if w.since.IsZero() {
		w.since = now
	}
	return p.Kind == "restart" || now.Sub(w.since) >= time.Duration(rule.Duration)*time.Second, true
}

func restartCount(raw string, now, window int64) (int, bool) {
	times := strings.Fields(raw)
	if len(times) > 16 {
		return 0, false
	}
	count := 0
	for _, x := range times {
		t, err := strconv.ParseInt(x, 10, 64)
		if err != nil || t <= 0 || t > now+10 {
			return 0, false
		}
		if t > now-window {
			count++
		}
	}
	return count, true
}

type dockerGuard struct{}

// One delivery owns the ledger until the result channel hands it back.
// Keep only current group members and never retain webhook configuration.
type dockerDelivery struct {
	alert    bool
	receipts map[uint64]time.Time
}

type dockerDeliveryKey struct{}

func (d dockerDelivery) prune(recipients map[uint64]*model.Notification) {
	for id, revision := range d.receipts {
		if n := recipients[id]; n == nil || !revision.Equal(n.UpdatedAt) {
			delete(d.receipts, id)
		}
	}
}

func (d dockerDelivery) wanted(n *model.Notification) bool {
	revision, seen := d.receipts[n.ID]
	return d.alert != (seen && revision.Equal(n.UpdatedAt))
}

func (d dockerDelivery) delivered(n *model.Notification) {
	if d.alert {
		d.receipts[n.ID] = n.UpdatedAt
	} else {
		delete(d.receipts, n.ID)
	}
}

func dockerDeliveryAllowed(ctx context.Context) bool {
	guard, _ := ctx.Value(dockerGuard{}).(func() bool)
	return guard == nil || guard()
}

func (m *dockerMonitor) transition(k dockerWatchKey, w *dockerWatch, server *model.Server, known, bad bool, now time.Time) {
	if w.cancel != nil {
		select {
		case ok := <-w.result:
			w.cancel()
			w.cancel = nil
			w.partial = !ok && len(w.receipts) > 0
			if ok {
				w.active = w.sending
				w.backoff = 0
				w.retry = time.Time{}
				if !w.active {
					w.incident = 0
					w.receipts = nil
				}
			} else {
				w.backoff = notificationRetryDelay(w.backoff)
				w.retry = now.Add(w.backoff)
			}
		default:
			if !known || bad != w.sending {
				w.cancel()
			}
			return
		}
	}
	if known && w.partial && bad != w.sending {
		// Cancel the other phase's retry. Only recipients that actually saw
		// the fault need recovery. A relapse gets a fresh native mute key.
		w.active = !bad
		w.partial = false
		w.retry = time.Time{}
		w.backoff = 0
		if bad {
			w.incident = 0
		}
	}
	if known && bad == w.active {
		w.retry = time.Time{}
		w.backoff = 0
		if !bad {
			w.incident = 0
		}
	}
	if !known || bad == w.active || now.Before(w.retry) {
		return
	}
	select {
	case m.slots <- struct{}{}:
	default:
		return
	}
	if w.incident == 0 {
		m.serial++
		w.incident = m.serial
	}
	a := k.rule
	phase := "ALERT"
	if !bad {
		phase = "RECOVERED"
	}
	target := ""
	if len(w.id) >= 12 {
		target = " container " + w.id[:12]
	}
	message := fmt.Sprintf("[Docker %s] %s · rule #%d · server #%d%s", phase, a.Rules[0].Docker.Kind, a.ID, server.ID, target)
	label := fmt.Sprintf("docker-%d-%d-%d-%t", a.ID, server.ID, w.incident, bad)
	owner := server.GetUserID()
	guard := func() bool {
		if !userIsAdmin(a.UserID) {
			return false
		}
		if paused, _ := pausedDocker(server.ID, k.name, time.Now()); paused {
			return false
		}
		current, ok := ServerShared.Get(server.ID)
		if !ok || current == nil || current.GetUserID() != owner {
			return false
		}
		AlertsLock.RLock()
		defer AlertsLock.RUnlock()
		return slices.Contains(Alerts, a) && a.Enabled()
	}
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), dockerGuard{}, guard), 30*time.Second)
	if w.receipts == nil {
		w.receipts = make(map[uint64]time.Time)
	}
	ctx = context.WithValue(ctx, dockerDeliveryKey{}, dockerDelivery{bad, w.receipts})
	result := make(chan bool, 1)
	w.sending, w.cancel, w.result = bad, cancel, result
	go func() {
		defer func() { <-m.slots }()
		result <- guard() && NotificationShared.sendNotification(ctx, a.NotificationGroupID, message, label)
	}()
}
