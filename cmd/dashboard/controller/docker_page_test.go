package controller

import (
	"github.com/nezhahq/nezha/model"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestDockerPages(t *testing.T) {
	p := pageCache{items: map[pageKey]pageBase{}}
	now := time.Unix(120, 0)
	a := pageKey{1, 1, 7, false}
	row := model.DockerContainer{ID: "a", Image: "web", Name: "a", State: "running"}
	b := row
	b.ID = "b"
	b.Name = "b"
	next := func(k pageKey, base, session, ver string, rows ...model.DockerContainer) model.DockerInventory {
		v := model.DockerInventory{Version: ver, Session: session, Containers: rows, Changes: []model.DockerChange{{Kind: "changed"}}}
		p.sync(k, &v, base, now)
		return v
	}
	require.Equal(t, "^0", next(a, "", "s", "1", row, b).Containers[1].Image)
	require.True(t, next(a, "1", "s", "1", row, b).Unchanged)
	row.State = "paused"
	row.Health = "starting"
	row.Name = "x"
	v := next(a, "1", "s", "2", row, b)
	require.Equal(t, "1", v.Base)
	require.Len(t, v.Edits, 1)
	require.Empty(t, v.Containers)
	require.Equal(t, 1, v.Keep)
	b.Image = "app:v2"
	v = next(a, "2", "s", "3", b)
	require.Equal(t, []string{"a"}, v.Removed)
	require.Equal(t, "app:v2", v.Containers[0].Image)
	row.ID = "c"
	require.Len(t, next(a, "3", "s", "4", b, row).Containers, 1)
	for _, k := range []pageKey{{2, 1, 7, false}, {1, 2, 7, false}, {1, 1, 8, false}} {
		require.Empty(t, next(k, "4", "s", "5", row).Base)
	}
	require.Empty(t, next(a, "4", "new", "6", row).Base)
	require.Empty(t, next(a, "5", "new", "7", row).Base)
	now = now.Add(time.Minute)
	require.Empty(t, next(a, "7", "new", "8", row).Base)
	for n := range 100 {
		next(pageKey{1, 1, uint64(n), false}, "", "s", "1", make([]model.DockerContainer, 100)...)
	}
	require.LessOrEqual(t, len(p.items), 64)
	require.LessOrEqual(t, p.rows, 4096)
}

func TestDockerAdminAfterEviction(t *testing.T) {
	for _, size := range []int{1, 100} {
		p := pageCache{items: map[pageKey]pageBase{}}
		start := time.Unix(100, 0)
		rows := make([]model.DockerContainer, size)
		read := func(id uint64, base, version string) model.DockerInventory {
			v := model.DockerInventory{Version: version, Session: "a", Containers: rows, Changes: []model.DockerChange{{Kind: "added"}}}
			p.sync(pageKey{1, 1, id, false}, &v, base, start.Add(time.Duration(id)))
			return v
		}
		for id := uint64(1); id <= 65; id++ {
			read(id, "", "first")
		}
		require.NotContains(t, p.items, pageKey{1, 1, 1, false})
		for id := uint64(1); id <= 65; id++ {
			v := read(id, "first", "first")
			require.True(t, v.Unchanged)
			require.Nil(t, v.Containers)
			require.Nil(t, v.Changes)
		}
		v := read(1, "first", "second")
		require.False(t, v.Unchanged)
		require.Empty(t, v.Base)
		require.Len(t, v.Containers, size)
		require.Len(t, v.Changes, 1)
	}
}
