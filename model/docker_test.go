package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	pb "github.com/nezhahq/nezha/proto"
	"github.com/stretchr/testify/require"
)

func TestDockerLifecycle(t *testing.T) {
	s := &Server{}
	InitServer(s)
	s.SetUserID(7)
	now := time.Now()
	stream := &raceProbeStream{}
	s.SetTaskStream(stream)
	view := func() DockerInventory { return s.DockerInventory(now) }
	require.Equal(t, "unavailable", view().Status)
	var seq uint64
	checkpoint := func(data string) {
		seq++
		s.ReceiveDocker(stream, &pb.TaskResult{Id: seq, Type: 0x444f4302, Successful: true, Data: `{"full":` + data + `}`}, now)
	}
	checkpoint("[]")
	require.Equal(t, "unavailable", view().Status)
	s.EnableDockerStream(stream, false, false)
	require.Equal(t, "pending", view().Status)
	a := DockerContainer{ID: strings.Repeat("a", 64), Name: "web", Image: "registry:5000/app:1", State: "running"}
	b := DockerContainer{ID: strings.Repeat("b", 64), Name: "cache", Image: "redis:7", State: "paused"}
	report := func(rows ...DockerContainer) {
		now = now.Add(5 * time.Second)
		data, err := json.Marshal(rows)
		require.NoError(t, err)
		checkpoint(string(data))
	}
	report(a)
	require.Empty(t, view().Changes)
	report(a, b)
	require.Equal(t, "added", view().Changes[0].Kind)
	report(b, a)
	require.Len(t, view().Changes, 1)
	a.Health = "unhealthy"
	report(a, b)
	require.Equal(t, "changed", view().Changes[0].Kind)
	last := view()
	for _, raw := range []string{"null", "[{}]", strings.Repeat(" ", (512<<10)+1)} {
		now = now.Add(5 * time.Second)
		checkpoint(raw)
		require.Equal(t, "error", view().Status)
		require.Equal(t, last.UpdatedAt, view().UpdatedAt)
		require.Equal(t, last.Containers, view().Containers)
		require.Equal(t, last.Changes, view().Changes)
	}
	a.ID = strings.Repeat("c", 64)
	report(a, b)
	require.Equal(t, "ready", view().Status)
	require.Equal(t, "rebuilt", view().Changes[0].Kind)
	report(a)
	require.Equal(t, "removed", view().Changes[0].Kind)
	now = now.Add(91 * time.Second)
	require.Equal(t, "stale", view().Status)
	s.SetUserID(8)
	require.Empty(t, view().Containers)
	require.Empty(t, view().Changes)
	s.SetTaskStream(&raceProbeStream{})
	report(a)
	require.Equal(t, "unavailable", view().Status)
	s.SetTaskStream(nil)
	require.Equal(t, "offline", view().Status)
}

func TestDockerDiffRenameAndReuse(t *testing.T) {
	old := DockerContainer{ID: "a", Name: "api"}
	rows := []DockerContainer{{ID: "a", Name: "web"}, {ID: "b", Name: "api"}}
	events := dockerChanges([]DockerContainer{old}, rows, nil, 1)
	require.Equal(t, "changed", events[0].Kind)
	require.Equal(t, "added", events[1].Kind)
	for i := range 100 {
		events = dockerChanges(nil, rows, events, int64(i))
	}
	require.Len(t, events, 20)
	require.EqualValues(t, 99, events[0].At)
}

func TestDockerReportProjection(t *testing.T) {
	row := `{"id":"` + strings.Repeat("a", 64) + `","name":"api","state":"running","image":"r/api:1","env":"PRIVATE"}`
	project := func(ok bool, data string) []DockerContainer {
		var snap dockerSnapshot
		snap.receive(&pb.TaskResult{Id: 1, Successful: ok, Data: `{"full":` + data + `}`}, time.Now())
		return snap.Containers
	}
	rows := project(true, "["+row+"]")
	require.Len(t, rows, 1)
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NotContains(t, string(data), "PRIVATE")
	require.Nil(t, project(true, "["+row+","+row+"]"))
	require.Nil(t, project(false, "[]"))
	require.Nil(t, project(true, "["+strings.Replace(row, "running", "private", 1)+"]"))
}
