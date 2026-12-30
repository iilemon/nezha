package model

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestDockerPackedPatch(t *testing.T) {
	a := DockerContainer{ID: strings.Repeat("a", 64), Image: "app:v1", State: "running", Name: "a"}
	b := DockerContainer{ID: strings.Repeat("c", 64), Name: "b", State: "running", Image: "^0"}
	full := dockerPatch{Full: []DockerContainer{a, b}}
	rows := full.apply(nil)
	require.Equal(t, a.Image, rows[1].Image)
	e := dockerPatch{Edit: map[string]dockerEdit{a.ID: {"renamed", "paused", ""}}}
	changed := e.apply(rows)
	require.Equal(t, a.Image, changed[1].Image)
	require.Equal(t, "running", rows[0].State)
	e.Remove = []string{a.ID}
	require.Nil(t, e.apply(rows))
	e.Remove = nil
	e.Upsert = []DockerContainer{a}
	require.Nil(t, e.apply(rows))
	for _, bad := range []string{"^-1", "^1", "^00", "^2"} {
		b.Image = bad
		require.Nil(t, (dockerPatch{Full: []DockerContainer{a, b}}).apply(nil))
	}
}
