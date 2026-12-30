package model

import (
	"encoding/json"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	pb "github.com/nezhahq/nezha/proto"
)

type DockerContainer struct {
	Compose   *bool       `json:"compose,omitempty"`
	Crash     bool        `json:"-"`
	Restarts  string      `json:"-"`
	Mode      string      `json:"network_mode,omitempty"`
	Ports     DockerPorts `json:"ports,omitempty"`
	Network   string      `json:"network,omitempty"`
	Published string      `json:"published,omitempty"`
	Created   int64       `json:"created,omitempty"`
	Started   int64       `json:"started,omitempty"`
	ID        string      `json:"id"`
	Name      string      `json:"name"`
	Image     string      `json:"image"`
	State     string      `json:"state"`
	Health    string      `json:"health,omitempty"`
}

type DockerChange struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	ID   string `json:"id"`
	At   int64  `json:"at"`
}

type DockerInventory struct {
	Manage     bool                 `json:"manage,omitempty"`
	Summary    *[4]int              `json:"summary,omitempty"`
	EventEpoch uint64               `json:"-"`
	EventLoss  uint64               `json:"-"`
	EngineDown bool                 `json:"-"`
	ServerTime int64                `json:"server_time,omitempty"`
	Session    string               `json:"-"`
	Base       string               `json:"base,omitempty"`
	Edits      map[string][3]string `json:"edits,omitempty"`
	Removed    []string             `json:"removed,omitempty"`
	Keep       int                  `json:"keep,omitempty"`
	Version    string               `json:"version,omitempty"`
	Unchanged  bool                 `json:"unchanged,omitempty"`
	Polling    bool                 `json:"polling,omitempty"`
	Status     string               `json:"status"`
	UpdatedAt  int64                `json:"updated_at"`
	Containers []DockerContainer    `json:"containers"`
	Changes    []DockerChange       `json:"changes"`
}

// Immutable after publication. The holder is replaced on disconnect, and
// shared through edits, so also pin the owner at stream admission.
type dockerSnapshot struct {
	DockerInventory
	owner       uint64
	lastAttempt time.Time
	shortKeys   bool
	delta       bool
	seq         uint64
	desynced    bool
	scanLate    bool
	lastFrame   time.Time
	lastRequest time.Time
}

func (s *Server) EnableDockerStream(stream pb.NezhaService_RequestTaskServer, delta bool, features ...bool) {
	if h := s.taskStream.Load(); h != nil && h.s == stream {
		h.docker.Store(&dockerSnapshot{DockerInventory: DockerInventory{Status: "pending", Manage: delta && len(features) > 0 && features[0]}, owner: s.GetUserID(), delta: delta, shortKeys: delta && len(features) == 2 && features[1], lastAttempt: time.Now()})
	}
}

// Bound byte lengths before matching. Counted repetitions expand into large
// regexp programs during initialization, even with discovery disabled.
var (
	dockerID    = regexp.MustCompile("^[a-f0-9]+$")
	dockerName  = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]*$")
	dockerImage = regexp.MustCompile("^[a-zA-Z0-9_./:@+\\[\\]-]+$")
	dockerState = regexp.MustCompile("^(created|restarting|running|removing|paused|exited|dead)$")
)

// Both receivers must still own the negotiated stream at publication.
func (s *Server) dockerReceiver(stream pb.NezhaService_RequestTaskServer, delta bool) (*taskStreamHolder, *dockerSnapshot) {
	h := s.taskStream.Load()
	if h == nil || h.s != stream {
		return nil, nil
	}
	prev := h.docker.Load()
	if prev == nil || prev.delta != delta || prev.owner != s.GetUserID() {
		return nil, nil
	}
	return h, prev
}

// One receiver per stream. Never keep agent-provided errors, raw JSON or
// partial results. Unknown keys are discarded by the typed projection.
func (s *Server) ReportDocker(stream pb.NezhaService_RequestTaskServer, ok bool, data string, now time.Time) {
	h, prev := s.dockerReceiver(stream, false)
	if prev == nil || prev.Status != "pending" && now.Sub(prev.lastAttempt) < time.Second {
		return
	}
	next := *prev
	next.lastAttempt = now
	next.Status = "error"
	if rows := parseDocker(ok, data); rows != nil {
		next.accept(rows, now)
	}
	h.docker.Store(&next)
}

func (snap *dockerSnapshot) accept(rows []DockerContainer, now time.Time) {
	snap.Status = "ready"
	snap.UpdatedAt = now.Unix()
	if snap.Containers != nil && slices.Equal(snap.Containers, rows) {
		return
	}
	if snap.Containers != nil {
		snap.Changes = dockerChanges(snap.Containers, rows, snap.Changes, now.Unix())
	}
	snap.Containers = rows
	snap.Version = nextDockerVersion()
	if snap.Session == "" {
		snap.Session = snap.Version
	}
}

func parseDocker(ok bool, data string) []DockerContainer {
	var rows []DockerContainer
	if !ok || len(data) > 512<<10 || json.Unmarshal([]byte(data), &rows) != nil || rows == nil || len(rows) > 512 {
		return nil
	}
	return validateRows(rows)
}

func validateRows(rows []DockerContainer) []DockerContainer {
	if len(rows) > 512 {
		return nil
	}
	ids, names := map[string]bool{}, map[string]bool{}
	size := 0
	for i, r := range rows {
		rows[i].Network, rows[i].Published = "", ""
		if len(r.Mode) > 255 || !dockerName.MatchString(strings.TrimPrefix(r.Mode, "container:")) {
			rows[i].Mode = ""
		}
		size += len(r.Ports)
		if size > (256<<10)+512*7 {
			return nil
		}
		if r.Created < 0 || r.Created > 253402300799 {
			rows[i].Created = 0
		}
		if r.State != "running" || r.Started < rows[i].Created || r.Started > 253402300799 {
			rows[i].Started = 0
		}
		if len(r.ID) != 64 || len(r.Name) > 255 || len(r.Image) > 512 || !dockerID.MatchString(r.ID) || !dockerName.MatchString(r.Name) || !dockerImage.MatchString(r.Image) || !dockerState.MatchString(r.State) || ids[r.ID] || names[r.Name] {
			return nil
		}
		switch r.Health {
		case "", "healthy", "unhealthy", "starting":
		default:
			return nil
		}
		ids[r.ID], names[r.Name] = true, true
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	return rows
}

// Match surviving IDs before pairing disappearing and newly-created IDs
// by name. A rename that frees the original name is not a rebuild.
func dockerChanges(before, after []DockerContainer, history []DockerChange, at int64) []DockerChange {
	const limit = 20
	old, missing := map[string]DockerContainer{}, map[string]DockerContainer{}
	current := map[string]bool{}
	for _, r := range after {
		current[r.ID] = true
	}
	for _, r := range before {
		old[r.ID] = r
		if !current[r.ID] {
			missing[r.Name] = r
		}
	}
	events := make([]DockerChange, 0, limit)
	add := func(kind string, r DockerContainer) {
		if len(events) < limit {
			events = append(events, DockerChange{Kind: kind, Name: r.Name, ID: r.ID, At: at})
		}
	}
	for _, r := range after {
		if prior, exists := old[r.ID]; exists {
			// An observation becoming unknown after a lost event stream isn't a lifecycle change.
			prior.Created, prior.Started = r.Created, r.Started
			if prior != r {
				add("changed", r)
			}
		} else if _, exists := missing[r.Name]; exists {
			add("rebuilt", r)
			delete(missing, r.Name)
		} else {
			add("added", r)
		}
	}
	for _, r := range before {
		if _, exists := missing[r.Name]; exists {
			add("removed", r)
		}
	}
	if len(events) == 0 {
		return history
	}
	return append(events, history[:min(len(history), limit-len(events))]...)
}

func (s *Server) DockerInventory(now time.Time) DockerInventory {
	h := s.taskStream.Load()
	if h == nil {
		return DockerInventory{Status: "offline"}
	}
	snap := h.docker.Load()
	if snap == nil || snap.owner != s.GetUserID() {
		return DockerInventory{Status: "unavailable"}
	}
	result := snap.DockerInventory
	if snap.scanLate || now.Sub(snap.lastAttempt) > 90*time.Second {
		result.Status = "stale"
	}
	return result
}

func (s *Server) CurrentDockerStream(stream pb.NezhaService_RequestTaskServer) bool {
	h := s.taskStream.Load()
	return h != nil && h.s == stream
}
