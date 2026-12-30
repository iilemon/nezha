package controller

import (
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
	"github.com/nezhahq/nezha/service/singleton"
)

// @Summary Read the current session's Docker inventory (JWT only)
// @Security BearerAuth
// @Tags server
// @Produce json
// @Param id path uint true "Server ID"
// @Param version query string false "Last inventory version"
// @Success 200 {object} model.CommonResponse[model.DockerInventory]
// @Router /server/{id}/containers [get]
func getDockerInventory(c *gin.Context) (*model.DockerInventory, error) {
	return readDockerInventory(c, false)
}

func readDockerInventory(c *gin.Context, tab bool) (*model.DockerInventory, error) {
	c.Header("Cache-Control", "private, no-store")
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	user, _ := c.Get(model.CtxKeyAuthorizedUser)
	caller, _ := user.(*model.User)
	if err != nil || id == 0 || caller == nil || caller.ID == 0 || APITokenFromContext(c) != nil {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	release, s, err := singleton.BeginServerControl(id, caller.ID, caller.Role.IsAdmin())
	if err != nil {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	defer release()
	if !s.HasPermission(c) || !patAllowsServer(c, id) {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	if tab && c.GetHeader("X-Nezha-User") != strconv.FormatUint(caller.ID, 10) {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	if !singleton.Conf.EnableDockerDiscovery || (tab && !singleton.Conf.EnableDockerUserTab) {
		return &model.DockerInventory{Status: "disabled"}, nil
	}
	now := time.Now()
	view := s.DockerInventory(now)
	key := pageKey{caller.ID, s.GetUserID(), id, tab}
	if tab {
		return pages.userPage(key, view, c.Query("probe") == "1", c.Query("patch") == "1", c.Query("version"), now), nil
	}

	if view.Status != "ready" {
		return &model.DockerInventory{Status: view.Status, UpdatedAt: view.UpdatedAt, Polling: view.Polling}, nil
	}
	view = adminProjection(view, caller.Role.IsAdmin())
	if c.Query("patch") == "1" && view.Version != "" {
		pages.sync(key, &view, c.Query("version"), now)
	} else if view.Version != "" && view.Version == c.Query("version") {
		view.Containers, view.Changes, view.Unchanged = nil, nil, true
	}
	return &view, nil
}

// Interactive sessions only. Registration stays stable for older clients
// requesting the disabled status. No workers are created when disabled.
func registerDocker(auth *gin.RouterGroup, patForbidden gin.HandlerFunc) {
	auth.GET("/server/:id/containers/tab", patForbidden, commonHandler(getUserContainers))
	auth.GET("/docker/containers", patForbidden, commonHandler(dockerFleet))
	auth.GET("/server/:id/containers", patForbidden, commonHandler(getDockerInventory))
}

func dockerAlertAdmin(c *gin.Context) bool {
	v, _ := c.Get(model.CtxKeyAuthorizedUser)
	u, _ := v.(*model.User)
	return u != nil && u.ID != 0 && u.Role.IsAdmin() && APITokenFromContext(c) == nil && singleton.Conf != nil && singleton.Conf.EnableDockerDiscovery
}
