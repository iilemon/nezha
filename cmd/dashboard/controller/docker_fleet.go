package controller

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
	"github.com/nezhahq/nezha/service/singleton"
)

const fleetBatch = 32

type fleetNode struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
	model.DockerInventory
}

type fleetPage struct {
	Disabled bool        `json:"disabled,omitempty"`
	Nodes    []fleetNode `json:"nodes"`
	Next     uint64      `json:"next,omitempty"`
}

// Version hints are not a selection or an authorization grant.
func fleetHints(raw string) map[uint64]string {
	if len(raw) > 4096 || strings.Count(raw, ",") >= fleetBatch {
		return nil
	}
	hints := make(map[uint64]string)
	for part := range strings.SplitSeq(raw, ",") {
		key, v, ok := strings.Cut(part, ":")
		if !ok || len(v) > 80 {
			continue
		}
		id, err := strconv.ParseUint(key, 10, 64)
		if err == nil && id > 0 {
			hints[id] = v
		}
	}
	return hints
}

// Snapshot projection only. Never call Docker, start a check or return host metadata.
func dockerFleet(c *gin.Context) (*fleetPage, error) {
	c.Header("Cache-Control", "private, no-store")
	u, _ := c.Get(model.CtxKeyAuthorizedUser)
	caller, _ := u.(*model.User)
	if caller == nil || caller.ID == 0 || APITokenFromContext(c) != nil {
		return nil, errors.New("permission denied")
	}
	result := &fleetPage{Nodes: []fleetNode{}}
	if !singleton.Conf.EnableDockerDiscovery {
		result.Disabled = true
		return result, nil
	}
	after, err := strconv.ParseUint(c.DefaultQuery("after", "0"), 10, 64)
	if err != nil {
		return nil, errors.New("invalid cursor")
	}
	versions := fleetHints(c.GetHeader("X-Nezha-Inventory"))
	ids := make([]uint64, 0)
	for id, s := range singleton.ServerShared.GetList() {
		if id > after && s != nil && s.HasPermission(c) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	now := time.Now()
	for _, id := range ids {
		release, s, err := singleton.BeginServerControl(id, caller.ID, caller.Role.IsAdmin())
		if err != nil {
			continue
		}
		if !s.HasPermission(c) || !patAllowsServer(c, id) {
			release()
			continue
		}
		if len(result.Nodes) == fleetBatch {
			release()
			result.Next = result.Nodes[fleetBatch-1].ID
			break
		}
		v := s.DockerInventory(now)
		if v.Status == "ready" {

			if v.Version != "" {
				if versions[id] == v.Version {
					v.Containers = nil
					v.Changes = nil
					v.Unchanged = true
				} else {
					pages.sync(pageKey{caller.ID, s.GetUserID(), id}, &v, versions[id], now)
				}
			}
		} else {
			// The fleet counts live observations only. Never retain stale rows in a browser.
			v = model.DockerInventory{Status: v.Status, UpdatedAt: v.UpdatedAt}
		}
		result.Nodes = append(result.Nodes, fleetNode{ID: id, Name: s.Name, DockerInventory: v})
		release()
	}
	return result, nil
}
