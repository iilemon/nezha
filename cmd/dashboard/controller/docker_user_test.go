package controller

import (
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
	"github.com/nezhahq/nezha/service/singleton"
	"github.com/stretchr/testify/require"
)

func TestDockerUserTab(t *testing.T) {
	cleanup, owner := setupMCPTest(t)
	defer cleanup()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/api/v1/server/7/containers/tab?probe=1", nil)
	c.Params = gin.Params{{Key: "id", Value: "7"}}
	_, err := getUserContainers(c)
	require.Error(t, err)
	c.Set(model.CtxKeyAuthorizedUser, &model.User{Common: model.Common{ID: owner}, Role: model.RoleMember})
	c.Request.Header.Set("X-Nezha-User", strconv.FormatUint(owner, 10))

	v, err := getUserContainers(c)
	require.NoError(t, err)
	require.Equal(t, "disabled", v.Status)
	singleton.Conf.DockerVisibility = "authorized"
	v, err = getUserContainers(c)
	require.NoError(t, err)
	require.Equal(t, "offline", v.Status)
	c.Request.Header.Set("X-Nezha-User", "200")
	_, err = getUserContainers(c)
	require.Error(t, err)
	c.Set(model.CtxKeyAuthorizedUser, &model.User{Common: model.Common{ID: 200}, Role: model.RoleMember})
	_, err = getUserContainers(c)
	require.Error(t, err)
}
func TestDockerUserProjection(t *testing.T) {
	v := model.DockerInventory{Status: "ready", Version: "v1", UpdatedAt: 10, Containers: []model.DockerContainer{{ID: "one", Created: 1, Started: 2, Image: "example", Name: "test"}}, Changes: []model.DockerChange{{ID: "private"}}}
	probe := userSnapshot(v, true, "")
	require.Nil(t, probe.Containers)
	require.Empty(t, probe.Version)
	same := userSnapshot(v, false, "v1")
	require.True(t, same.Unchanged)
	require.Nil(t, same.Containers)
	view := userSnapshot(v, false, "")
	require.Nil(t, view.Changes)

	require.EqualValues(t, 2, view.Containers[0].Started)

	for _, status := range []string{"offline", "stale", "error", "unavailable"} {
		v.Status = status
		require.Nil(t, userSnapshot(v, false, "").Containers)
	}
	v.Status = "error"
	v.UpdatedAt = 0
	require.Equal(t, "unavailable", userSnapshot(v, true, "").Status)
}

func TestDockerUserPageIsolation(t *testing.T) {
	now := time.Unix(100, 0)
	p := pageCache{items: map[pageKey]pageBase{}}
	k := pageKey{1, 1, 7, false}
	v := model.DockerInventory{Status: "ready", Session: "a", Version: "1", Changes: []model.DockerChange{{Name: "private"}}, Containers: []model.DockerContainer{{ID: "a", Name: "a", Image: "app"}, {ID: "b", Name: "b", Image: "app"}}}
	p.sync(k, &v, "", now)
	v.Containers[1].Image = "app"
	get := func(base string) *model.DockerInventory { return p.userPage(k, v, false, true, base, now) }
	require.Empty(t, p.userPage(k, v, true, true, "1", now).Version)
	require.Len(t, p.items, 1)
	require.Zero(t, p.userPage(k, v, true, false, "", now).ServerTime)
	require.Zero(t, publicSnapshot(v, false).ServerTime)
	require.Equal(t, now.Unix(), p.userPage(k, v, false, false, "", now).ServerTime)
	full := get("1")
	require.Equal(t, "^0", full.Containers[1].Image)
	require.Nil(t, full.Changes)
	require.Equal(t, now.Unix(), full.ServerTime)
	require.True(t, get("1").Unchanged)
	v.Version = "2"
	v.Containers[0].Name = "renamed"
	v.Containers = v.Containers[:1]
	delta := get("1")
	require.Equal(t, "1", delta.Base)
	require.Equal(t, []string{"b"}, delta.Removed)
	require.Equal(t, "renamed", delta.Edits["a"][0])
	require.Empty(t, delta.Changes)
	require.Empty(t, get("lost").Base)
	require.Empty(t, p.userPage(k, v, false, false, "1", now).Base)
	v.Status = "error"
	require.Nil(t, get("2").Containers)
	v.Status = "ready"
	v.Version = "3"
	v.Session = "b"
	require.Empty(t, get("2").Base)
}

func TestDockerPublicAccess(t *testing.T) {
	cleanup, _ := setupMCPTest(t)
	defer cleanup()
	node, _ := singleton.ServerShared.Get(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/api/v1/server/7/containers/tab?patch=1&version=spoof", nil)
	c.Request.Header.Set("X-Nezha-User", "0")
	c.Params = gin.Params{{Key: "id", Value: "7"}}
	require.Equal(t, "hidden", visibility(model.ConfigDashboard{}))
	singleton.Conf.DockerVisibility = "authorized"
	require.Equal(t, "authorized", visibility(singleton.Conf.ConfigDashboard))
	_, err := getUserContainers(c)
	require.Error(t, err)
	singleton.Conf.DockerVisibility = "public"
	node.HideForGuest = true
	_, err = getUserContainers(c)
	require.Error(t, err)
	node.HideForGuest = false
	singleton.Conf.ForceAuth = true
	_, err = getUserContainers(c)
	require.Error(t, err)
	singleton.Conf.ForceAuth = false
	v, err := getUserContainers(c)
	require.NoError(t, err)
	require.Empty(t, v.Version)
	require.Nil(t, v.Containers)
	singleton.Conf.DockerVisibility = "invalid"
	require.Equal(t, "hidden", visibility(singleton.Conf.ConfigDashboard))
}
