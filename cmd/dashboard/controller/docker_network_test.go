package controller

import (
	"encoding/json"
	"github.com/nezhahq/nezha/model"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
	"time"
)

func TestDockerNetworkProjection(t *testing.T) {
	var row model.DockerContainer
	require.NoError(t, json.Unmarshal([]byte(`{"id":"a","name":"app","network_mode":"container:secret","ports":[{"IP":"192.0.2.3","PublicPort":18080,"PrivatePort":80,"Type":"tcp","extra":"private"},{"IP":"2001:db8::1","PublicPort":18080,"PrivatePort":80,"Type":"tcp"},{"PrivatePort":53,"Type":"udp"}]}`), &row))
	raw := model.DockerInventory{Status: "ready", Version: "v1", Session: "s", Containers: []model.DockerContainer{row}}
	p := pageCache{items: map[pageKey]pageBase{}}
	k := pageKey{1, 1, 1, false}
	now := time.Now()
	read := func(admin bool, base string) model.DockerInventory {
		v := adminProjection(raw, admin)
		p.sync(k, &v, base, now)
		return v
	}
	check := func(v model.DockerInventory) {
		data, err := json.Marshal(v)
		require.NoError(t, err)
		for _, secret := range []string{"192.0.2.", "2001:", "18080", "secret", "private", "network_mode", "ports", "Type"} {
			require.NotContains(t, string(data), secret)
		}
	}
	admin := read(true, "")
	require.Contains(t, string(admin.Containers[0].Ports), "18080")
	require.NotContains(t, string(admin.Containers[0].Ports), "private")
	member := read(false, admin.Version)
	require.Equal(t, row.Ports, member.Containers[0].Ports)
	require.False(t, member.Unchanged)
	require.Empty(t, member.Base)
	require.Equal(t, "shared", member.Containers[0].Network)
	require.Equal(t, "2", member.Containers[0].Published)
	require.True(t, read(false, member.Version).Unchanged)
	user := p.userPage(k, raw, false, true, "", now)
	check(*publicSnapshot(raw, false))
	require.Equal(t, row.Ports, user.Containers[0].Ports)
	require.Equal(t, "2", user.Containers[0].Published)
	raw.Version = "v2"
	raw.Containers = []model.DockerContainer{{ID: "a", Name: "app", Mode: "secret-net", Ports: "[]"}}
	delta := p.userPage(k, raw, false, true, user.Version, now)
	require.Equal(t, "secret-net", delta.Containers[0].Mode)
	require.Equal(t, "v1", delta.Base)
	require.Equal(t, "custom", delta.Containers[0].Network)
	require.Equal(t, "0", delta.Containers[0].Published)
	check(*publicSnapshot(raw, false))
	require.Equal(t, "secret-net", read(true, member.Version).Containers[0].Mode)
	for _, ports := range []string{"null", "[{}]", `[{"PrivatePort":88,"IP":"private","Type":"tcp"}]`, "[" + strings.Repeat("{},", 64) + "{}]"} {
		var r model.DockerContainer
		require.NoError(t, json.Unmarshal([]byte(`{"ports":`+ports+"}"), &r))
		_, count := r.NetworkSummary()
		require.Contains(t, []string{"", "limit"}, count)
	}
}
