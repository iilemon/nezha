package singleton

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
	"regexp"
	"sync"
	"time"
)

const DockerControlType = 0x444f4303

type DockerOperation struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Action  string `json:"action"`
	Value   string `json:"value,omitempty"`
	Old     int    `json:"old,omitempty"`
	Token   string `json:"token,omitempty"`
	Confirm string `json:"confirm,omitempty"`
}
type DockerRequest struct {
	DockerOperation
	Request string
	Expires int64
}
type DockerReply struct {
	Request string `json:"request,omitempty"`
	Code    string `json:"code"`
	Token   string `json:"token,omitempty"`
	Before  string `json:"before,omitempty"`
	After   string `json:"after,omitempty"`
	Compose bool   `json:"compose,omitempty"`
}

type pendingDocker struct {
	server   *model.Server
	request  string
	response chan DockerReply
}
type dockerTicket struct {
	op                 DockerOperation
	user, owner, epoch uint64
	session            string
	until              time.Time
}
type dockerPause struct {
	name    string
	until   time.Time
	deleted bool
}

var operations = struct {
	sync.Mutex
	pending map[uint64]pendingDocker
	plans   map[uint64]dockerTicket
	pauses  map[uint64][]dockerPause
}{pending: map[uint64]pendingDocker{}, plans: map[uint64]dockerTicket{}, pauses: map[uint64][]dockerPause{}}
var invalidDocker = errors.New("container operation not available, refresh and preview again")
var safeValue = regexp.MustCompile("^[a-z0-9.-]*$")

func DockerResult(server *model.Server, raw string) {
	var r DockerReply
	if len(raw) > 1024 || json.Unmarshal([]byte(raw), &r) != nil {
		return
	}
	operations.Lock()
	defer operations.Unlock()
	if p, ok := operations.pending[server.ID]; ok && p.server == server && p.request == r.Request {
		select {
		case p.response <- r:
		default:
		}
	}
}
func (op DockerOperation) valid() bool {
	if len(op.ID) != 64 || len(op.Name) > 255 || len(op.Token) > 64 || len(op.Value) > 20 || !safeValue.MatchString(op.Value) {
		return false
	}
	switch op.Action {
	case "delete":
		return op.Name != "" && (op.Token == "" || op.Confirm == op.Name)
	case "start", "stop", "restart", "policy", "memory", "cpu", "port":
		return true
	}
	return false
}
func ControlDocker(ctx context.Context, id, user uint64, op DockerOperation) (*DockerReply, error) {
	if !op.valid() || user == 0 || !userIsAdmin(user) {
		return nil, invalidDocker
	}
	release, s, err := BeginServerControl(id, user, true)
	if err != nil {
		return nil, invalidDocker
	}
	epoch := ServerControlEpoch(id)
	owner := s.GetUserID()
	v := s.DockerInventory(time.Now())
	release()
	valid := func(view model.DockerInventory) bool {
		if !view.Manage || view.Status != "ready" || view.Session == "" || view.Session != v.Session {
			return false
		}
		for _, row := range view.Containers {
			if row.ID == op.ID && row.Name == op.Name {
				return op.Action != "delete" || row.State == "exited"
			}
		}
		return false
	}
	if !valid(v) {
		return nil, invalidDocker
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, invalidDocker
	}
	p := pendingDocker{s, hex.EncodeToString(nonce[:]), make(chan DockerReply, 1)}
	confirm := op.Token != ""
	op.Confirm = ""
	key := dockerTicket{op, user, owner, epoch, v.Session, time.Time{}}
	operations.Lock()
	now := time.Now()
	for k, plan := range operations.plans {
		if now.After(plan.until) {
			delete(operations.plans, k)
		}
	}
	if _, ok := operations.pending[id]; ok || len(operations.pending) >= 32 || len(operations.plans) >= 256 && !confirm {
		operations.Unlock()
		return nil, invalidDocker
	}
	if confirm {
		plan := operations.plans[id]
		key.until = plan.until
		if key != plan || !now.Before(key.until) {
			operations.Unlock()
			return nil, invalidDocker
		}
	}
	delete(operations.plans, id)
	operations.pending[id] = p
	operations.Unlock()
	defer func() { operations.Lock(); delete(operations.pending, id); operations.Unlock() }()
	if confirm && op.Action == "delete" {
		op.Confirm = op.Name
	}
	request := DockerRequest{op, p.request, now.Unix() + 8}
	raw, _ := json.Marshal(request)
	admit := func() (func(), error) {
		rel, current, e := BeginServerControl(id, user, true)
		if e != nil {
			return nil, e
		}
		if ctx.Err() != nil || current != s || !userIsAdmin(user) || ServerControlTransitioning(id) || ServerControlEpoch(id) != epoch || s.GetUserID() != owner || !valid(s.DockerInventory(time.Now())) || time.Now().Unix() >= request.Expires {
			rel()
			return nil, invalidDocker
		}
		if confirm {
			pauseDocker(id, op.Name, false)
			if op.Action == "port" {
				pauseDocker(id, "ndm-"+op.ID[:24], true)
			}
		}
		return rel, nil
	}
	if s.QueueTaskGuarded(&pb.Task{Type: DockerControlType, Data: string(raw)}, admit) != nil {
		return nil, invalidDocker
	}
	select {
	case <-ctx.Done():
		return nil, invalidDocker
	case <-time.After(45 * time.Second):
		return nil, invalidDocker
	case r := <-p.response:
		if !userIsAdmin(user) || ServerControlEpoch(id) != epoch || s.GetUserID() != owner {
			return nil, invalidDocker
		}
		r.Request = ""
		switch r.Code {
		case "preview":
			if confirm || len(r.Token) != 32 || len(r.Before) > 24 || len(r.After) > 24 || !safeValue.MatchString(r.Before+r.After+r.Token) {
				return nil, invalidDocker
			}
			key.op.Token = r.Token
			key.until = time.Now().Add(25 * time.Second)
			operations.Lock()
			operations.plans[id] = key
			operations.Unlock()
			return &r, nil
		case "done", "reverted", "uncertain", "refused", "conflict":
			if confirm && (r.Code == "refused" || r.Code == "conflict") {
				clearPause(id, op.Name)
			}
			if r.Code == "done" && confirm && op.Action == "delete" {
				pauseDocker(id, op.Name, true)
			}
			return &DockerReply{Code: r.Code}, nil
		}
	}
	return nil, invalidDocker
}
func pauseDocker(id uint64, name string, deleted bool) {
	operations.Lock()
	defer operations.Unlock()
	now := time.Now()
	for k, all := range operations.pauses {
		live := all[:0]
		for _, p := range all {
			if p.until.After(now) && (k != id || p.name != name) {
				live = append(live, p)
			}
		}
		if len(live) == 0 {
			delete(operations.pauses, k)
		} else {
			operations.pauses[k] = live
		}
	}
	if len(operations.pauses) < 256 && len(operations.pauses[id]) < 64 {
		operations.pauses[id] = append(operations.pauses[id], dockerPause{name, now.Add(55 * time.Second), deleted})
	}
}
func pausedDocker(id uint64, name string, now time.Time) (bool, bool) {
	operations.Lock()
	defer operations.Unlock()
	for _, p := range operations.pauses[id] {
		if p.name == name && now.Before(p.until) {
			return true, p.deleted
		}
	}
	return false, false
}

func clearPause(id uint64, name string) {
	operations.Lock()
	defer operations.Unlock()
	for i, p := range operations.pauses[id] {
		if p.name == name {
			operations.pauses[id][i].until = time.Time{}
		}
	}
}
