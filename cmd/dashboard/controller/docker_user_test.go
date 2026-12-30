package controller

import (
	"net/http/httptest"
	"strconv"
	"testing"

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
	singleton.Conf.EnableDockerDiscovery = true
	v, err := getUserContainers(c)
	require.NoError(t, err)
	require.Equal(t, "disabled", v.Status)
	singleton.Conf.EnableDockerUserTab = true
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
