package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	pb "github.com/nezhahq/nezha/proto"
	"github.com/stretchr/testify/require"
)

func TestDockerDeltaAndKeepalive(t *testing.T) {
	s := &Server{}
	InitServer(s)
	stream := &raceProbeStream{}
	s.SetTaskStream(stream)
	s.EnableDockerStream(stream, true)
	now := time.Now()
	send := func(seq uint64, p any) bool {
		now = now.Add(time.Second)
		data, err := json.Marshal(p)
		require.NoError(t, err)
		return s.ReceiveDocker(stream, &pb.TaskResult{Type: 0x444f4302, Id: seq, Data: string(data), Successful: p != nil}, now)
	}
	beat := func(value string) bool {
		now = now.Add(20 * time.Second)
		return s.ReceiveDocker(stream, &pb.TaskResult{Type: TaskTypeKeepalive, Data: value}, now)
	}
	view := func() DockerInventory { return s.DockerInventory(now) }
	a := DockerContainer{ID: strings.Repeat("a", 64), Name: "one", Image: "repo:1", State: "running"}
	b := DockerContainer{ID: strings.Repeat("b", 64), Name: "two", Image: "repo:1", State: "exited"}
	full := map[string]any{"full": []DockerContainer{a}}
	require.False(t, send(1, full))
	version := view().Version
	require.NotEmpty(t, version)
	for range 10 {
		require.False(t, beat("1:20:e"))
	}
	require.Equal(t, "ready", view().Status)
	require.Equal(t, version, view().Version)
	beat("1:361:p")
	require.Equal(t, "stale", view().Status)
	require.True(t, view().Polling)
	beat("1:1:e")
	require.Equal(t, "ready", view().Status)
	require.False(t, send(2, map[string]any{"upsert": []DockerContainer{b}}))
	require.NotEqual(t, version, view().Version)
	require.Equal(t, "added", view().Changes[0].Kind)
	require.False(t, send(1, full))
	require.Len(t, view().Containers, 2)
	require.True(t, send(4, map[string]any{"remove": []string{a.ID}}))
	require.Equal(t, "error", view().Status)
	require.Len(t, view().Containers, 2)
	require.False(t, send(3, map[string]any{"remove": []string{b.ID}}))
	require.Len(t, view().Containers, 2)
	require.True(t, beat("4:1:e"))
	require.False(t, send(5, full))
	require.Equal(t, "ready", view().Status)
	require.Len(t, view().Containers, 1)
	require.False(t, send(6, nil))
	require.Equal(t, "error", view().Status)
	require.False(t, send(7, struct{}{}))
	require.Equal(t, "ready", view().Status)
	require.True(t, beat("8:1:e"))
	require.False(t, send(9, map[string]any{"full": []DockerContainer{}}))
	require.Empty(t, view().Containers)
	require.NotNil(t, view().Containers)
	require.False(t, send(10, map[string]any{"remove": []string{b.ID}}))
	require.Equal(t, "error", view().Status)
	require.False(t, send(11, full))
	before := view()
	require.False(t, send(12, map[string]any{"remove": []string{a.ID}, "upsert": []DockerContainer{a}}))
	require.Equal(t, before.Containers, view().Containers)
	s.SetTaskStream(&raceProbeStream{})
	require.False(t, send(13, full))
	require.Nil(t, view().Containers)
}

func TestDockerUntrustedClock(t *testing.T) {
	for _, v := range []struct {
		stamp string
		want  int64
	}{{"0", 0}, {"50", 0}, {"500", 0}, {"100", 90}} {
		var snap dockerSnapshot
		data := `{"sampled":` + v.stamp + `,"full":[{"id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","name":"app","image":"repo","state":"running","started":90}]}`
		snap.receive(&pb.TaskResult{Id: 1, Successful: true, Data: data}, time.Unix(100, 0))
		if len(snap.Containers) != 1 || snap.Containers[0].Started != v.want {
			t.Fatal(v, snap)
		}
	}
}
