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
	if err != nil || id == 0 || caller != nil && caller.ID == 0 || APITokenFromContext(c) != nil {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}

	if tab {
		var uid uint64
		if caller != nil {
			uid = caller.ID
		}
		if c.GetHeader("X-Nezha-User") != strconv.FormatUint(uid, 10) {
			return nil, singleton.Localizer.ErrorT("permission denied")
		}
		var mode string
		singleton.Conf.WithReadLock(func() { mode = visibility(singleton.Conf.ConfigDashboard) })
		if mode == "hidden" {
			return &model.DockerInventory{Status: "disabled"}, nil
		}
		node, ok := singleton.ServerShared.Get(id)
		if !ok || node == nil || !userCanViewServer(c, node) {
			return nil, singleton.Localizer.ErrorT("permission denied")
		}
		if caller == nil || !node.HasPermission(c) {
			if mode != "public" || caller == nil && singleton.Conf.ForceAuth {
				return nil, singleton.Localizer.ErrorT("permission denied")
			}
			return publicSnapshot(node.DockerInventory(time.Now()), c.Query("probe") == "1"), nil
		}
	}
	if caller == nil {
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
	view.ServerTime = now.Unix()
	if c.Query("patch") == "1" && view.Version != "" {
		pages.sync(key, &view, c.Query("version"), now)
	} else if view.Version != "" && view.Version == c.Query("version") {
		view.Containers, view.Changes, view.Unchanged = nil, nil, true
	}
	return &view, nil
}

func registerDocker(auth, optionalAuth *gin.RouterGroup, patForbidden gin.HandlerFunc) {
	auth.POST("/server/:id/containers/control", patForbidden, commonHandler(controlDocker))
	auth.PATCH("/docker/visibility", patForbidden, commonHandler(setDockerVisibility))
	optionalAuth.GET("/server/:id/containers/tab", patForbidden, dockerRead(getUserContainers))
	auth.GET("/docker/containers", patForbidden, dockerRead(dockerFleet))
	auth.GET("/server/:id/containers", patForbidden, dockerRead(getDockerInventory))
}

func dockerAlertAdmin(c *gin.Context) bool {
	v, _ := c.Get(model.CtxKeyAuthorizedUser)
	u, _ := v.(*model.User)
	return u != nil && u.ID != 0 && u.Role.IsAdmin() && APITokenFromContext(c) == nil && singleton.Conf != nil
}

func visibility(cfg model.ConfigDashboard) string {
	switch cfg.DockerVisibility {
	case "authorized", "public":
		return cfg.DockerVisibility
	case "":
		if cfg.EnableDockerUserTab {
			return "authorized"
		}
	}
	return "hidden"
}
func setDockerVisibility(c *gin.Context) (any, error) {
	var form struct{ Mode string }
	if !dockerAlertAdmin(c) || c.ShouldBindJSON(&form) != nil || form.Mode != "hidden" && form.Mode != "authorized" && form.Mode != "public" {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	cfg := singleton.Conf
	return nil, cfg.WithWriteLock(func(save func() error) error {
		before, legacy := cfg.DockerVisibility, cfg.EnableDockerUserTab
		cfg.DockerVisibility, cfg.EnableDockerUserTab = form.Mode, false
		if err := save(); err != nil {
			cfg.DockerVisibility, cfg.EnableDockerUserTab = before, legacy
			return err
		}
		return nil
	})
}

func controlDocker(c *gin.Context) (*singleton.DockerReply, error) {
	c.Header("Cache-Control", "private, no-store")
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	var op singleton.DockerOperation
	if err != nil || id == 0 || !dockerAlertAdmin(c) || c.Request.ContentLength < 0 || c.Request.ContentLength > 1536 || c.ShouldBindJSON(&op) != nil {
		return nil, singleton.Localizer.ErrorT("permission denied")
	}
	user := c.MustGet(model.CtxKeyAuthorizedUser).(*model.User)
	return singleton.ControlDocker(c.Request.Context(), id, user.ID, op)
}
