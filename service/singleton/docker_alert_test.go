package singleton

import (
	"context"
	"github.com/nezhahq/nezha/model"
	"testing"
	"time"
)

func TestDockerWindows(t *testing.T) {
	for _, tt := range []struct {
		kind     string
		duration int
	}{
		{"stopped", 60}, {"unhealthy", 180}, {"missing", 120}, {"engine", 120}, {"restart", 300},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			var w dockerWatch
			rule := &model.Rule{Docker: &model.DockerCondition{Kind: tt.kind, Count: 3}, Duration: uint64(tt.duration)}
			v := model.DockerInventory{Session: "s", Status: "ready", EventEpoch: 1}
			r := model.DockerContainer{ID: "a", State: "running", Health: "healthy"}
			sample := func(sec int) bool {
				known, bad := w.observe(rule, v, r, time.Unix(1000+int64(sec), 0))
				return known && bad
			}
			if sample(-1) {
				t.Fatal("baseline")
			}
			switch tt.kind {
			case "restart":
				r.State = "restarting"
				r.Restarts = "999 1000"
				if sample(0) {
					t.Fatal("two")
				}
				r.Restarts = "998 999 1000"
				if !sample(0) {
					t.Fatal("three")
				}
				for i := 1; i <= 300; i++ {
					sample(i)
				}
				r.State = "running"
				if ok, bad := w.observe(rule, v, r, time.Unix(1301, 0)); !ok || bad {
					t.Fatal("restart expiry")
				}
				v.EventEpoch = 0
				if ok, _ := w.observe(rule, v, r, time.Unix(1302, 0)); ok {
					t.Fatal("legacy restart recovery")
				}
				v.EventEpoch = 1
				v.Polling = true
				if ok, _ := w.observe(rule, v, r, time.Unix(1302, 0)); ok {
					t.Fatal("polling")
				}
				return
			case "engine":
				v.Status = "error"
				if sample(0) {
					t.Fatal("proxy")
				}
				v.EngineDown = true
			case "missing":
				r = model.DockerContainer{}
			case "stopped":
				r.State = "exited"
				if sample(0) {
					t.Fatal("normal")
				}
				r.Crash = true
			case "unhealthy":
				r.Health = ""
				if sample(0) {
					t.Fatal("unknown")
				}
				r.Health = "unhealthy"
			}
			for i := 0; i < tt.duration; i++ {
				if sample(i) {
					t.Fatal("premature", i)
				}
			}
			if !sample(tt.duration) {
				t.Fatal("boundary")
			}
			w.active = true
			for _, status := range []string{"offline", "pending", "stale", "error"} {
				v.Status = status
				v.EngineDown = false
				if known, _ := w.observe(rule, v, r, time.Unix(int64(1001+tt.duration), 0)); known || !w.active {
					t.Fatal("false recovery", status)
				}
			}
			v.Status = "ready"
			r = model.DockerContainer{ID: "b", State: "running", Health: "healthy"}
			if ok, bad := w.observe(rule, v, r, time.Unix(int64(1002+tt.duration), 0)); !ok || bad {
				t.Fatal("replacement")
			}
		})
	}
}
func TestDockerAlertDeliveryGuard(t *testing.T) {
	ctx := context.WithValue(context.Background(), dockerGuard{}, func() bool { return false })
	if dockerDeliveryAllowed(ctx) || !dockerDeliveryAllowed(context.Background()) {
		t.Fatal("guard")
	}
	if notificationRetryDelay(0) != 30*time.Second || notificationRetryDelay(time.Hour) != 15*time.Minute {
		t.Fatal("backoff")
	}
}

func TestDockerAlertBackoffAndRecovery(t *testing.T) {
	var m dockerMonitor
	w := new(dockerWatch)
	a := &model.AlertRule{Rules: []*model.Rule{{Type: "docker", Docker: &model.DockerCondition{Kind: "engine"}}}}
	k := dockerWatchKey{a, ""}
	now := time.Unix(100, 0)
	sample := func(sent, ok bool, at time.Time) {
		w.sending = sent
		w.cancel = func() {}
		w.result = make(chan bool, 1)
		w.result <- ok
		m.transition(k, w, nil, true, sent, at)
	}
	sample(true, false, now)
	if w.active || w.retry != now.Add(30*time.Second) {
		t.Fatal("initial failure")
	}
	sample(true, false, now.Add(30*time.Second))
	if w.active || w.retry != now.Add(90*time.Second) {
		t.Fatal("retry")
	}
	sample(true, true, now.Add(90*time.Second))
	if !w.active || w.backoff != 0 {
		t.Fatal("incident")
	}
	m.transition(k, w, nil, false, false, now.Add(93*time.Second))
	if !w.active {
		t.Fatal("unknown resolved")
	}
	sample(false, true, now.Add(96*time.Second))
	if w.active {
		t.Fatal("recovery")
	}
}

func TestDockerPlannedOperations(t *testing.T) {
	const id = 77777
	defer func() { operations.Lock(); delete(operations.pauses, id); operations.Unlock() }()
	pauseDocker(id, "api", false)
	if paused, deleted := pausedDocker(id, "api", time.Now()); !paused || deleted {
		t.Fatal("maintenance")
	}
	if paused, _ := pausedDocker(id, "worker", time.Now()); paused {
		t.Fatal("neighbor")
	}
	if paused, _ := pausedDocker(id+1, "api", time.Now()); paused {
		t.Fatal("other server")
	}
	if paused, _ := pausedDocker(id, "api", time.Now().Add(time.Minute)); paused {
		t.Fatal("unbounded")
	}
	pauseDocker(id, "api", true)
	if _, deleted := pausedDocker(id, "api", time.Now()); !deleted {
		t.Fatal("planned deletion")
	}
	clearPause(id, "api")
	if paused, _ := pausedDocker(id, "api", time.Now()); paused {
		t.Fatal("refused action")
	}
}
