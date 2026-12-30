package singleton

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
)

// Fixed read-only inventory, no deliveries, multiple rules on one live node.
func BenchmarkDockerSameNode(b *testing.B) {
	s := &model.Server{Common: model.Common{ID: 7, UserID: 99}}
	model.InitServer(s)
	stream := newCapturedTaskStream()
	s.SetTaskStream(stream)
	s.EnableDockerStream(stream, false, false)
	lease := s.AttachStateStream(alertTestStateStream{})
	defer lease.Clear()
	rows := make([]model.DockerContainer, 64)
	for i := range rows {
		rows[i] = model.DockerContainer{ID: fmt.Sprintf("%064x", i+1), Name: fmt.Sprintf("app%d", i), Image: "sample", State: "running"}
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		b.Fatal(err)
	}
	now := time.Now()
	s.ReceiveDocker(stream, &pb.TaskResult{Type: 0x444f4302, Id: 1, Successful: true, Data: `{"full":` + string(raw) + `}`}, now)
	if !lease.UpdateState(&model.HostState{}, now) || len(dockerObservation(s, time.Now()).Containers) != len(rows) {
		b.Fatal("missing sample")
	}
	prev, users := ServerShared, UserInfoMap
	defer func() { ServerShared, UserInfoMap = prev, users }()
	ServerShared = &ServerClass{class: class[uint64, *model.Server]{list: map[uint64]*model.Server{s.ID: s}}}
	UserInfoMap = map[uint64]model.UserInfo{99: {Role: model.RoleAdmin}}
	for _, count := range []int{1, 32} {
		b.Run(fmt.Sprintf("rules%d", count), func(b *testing.B) {
			var m dockerMonitor
			rules := make([]*model.AlertRule, count)
			for i := range rules {
				rules[i] = &model.AlertRule{
					Common: model.Common{ID: uint64(i + 1), UserID: 99}, TriggerMode: 1, NotificationGroupID: 1,
					Rules: []*model.Rule{{Type: "docker", Docker: &model.DockerCondition{Kind: "missing"}, Duration: 3,
						Cover: model.RuleCoverIgnoreAll, Ignore: map[uint64]bool{7: true}}},
				}
			}
			m.tick(rules, time.Now())
			b.ReportAllocs()
			for b.Loop() {
				m.tick(rules, time.Now())
			}
			if len(m.watches) != count*len(rows) || dockerObservation(s, time.Now()).Status != "ready" {
				b.Fatal("sample stale or coverage changed")
			}
		})
	}
}
