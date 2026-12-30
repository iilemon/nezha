package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDockerAlertBoundaries(t *testing.T) {
	r := &Rule{Type: "docker", Cover: 1, Duration: 60, Ignore: map[uint64]bool{1: true}, Docker: &DockerCondition{Kind: "stopped"}}
	a := AlertRule{Rules: []*Rule{r}, NotificationGroupID: 1, TriggerMode: 1}
	a.UserID = 1
	if a.DockerTarget() != 1 || a.IsSafeToEvaluate() {
		t.Fatal("routing")
	}
	a.FailTriggerTasks = []uint64{3}
	if a.DockerTarget() != 0 {
		t.Fatal("task")
	}
	a.FailTriggerTasks = nil
	r.Docker.Kind = "invalid"
	if a.DockerTarget() != 0 {
		t.Fatal("kind")
	}
	var c DockerContainer
	if json.Unmarshal([]byte(`{"crash":true,"restarts":"1 2","name":"web"}`), &c) != nil || !c.Crash || c.Restarts == "" || c.Name != "web" {
		t.Fatal("decode")
	}
	raw, _ := json.Marshal(c)
	if strings.Contains(string(raw), "crash") || strings.Contains(string(raw), "restarts") {
		t.Fatal("leak")
	}
}
