package controller

import (
	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
)

func getUserContainers(c *gin.Context) (*model.DockerInventory, error) {
	return readDockerInventory(c, true)
}

// Require a previously successful sample, including a genuine empty list.
// On failure never expose the previous rows, change history, or unrelated metadata.
func userSnapshot(v model.DockerInventory, probe bool, version string) *model.DockerInventory {
	out := &model.DockerInventory{Status: v.Status}
	if v.UpdatedAt == 0 && v.Status != "ready" && v.Status != "offline" {
		out.Status = "unavailable"
	}
	if probe || out.Status != "ready" {
		return out
	}
	out.UpdatedAt = v.UpdatedAt
	out.Version = v.Version
	if version != "" && version == v.Version {
		out.Unchanged = true
		return out
	}
	out.Containers = make([]model.DockerContainer, len(v.Containers))
	for i, r := range v.Containers {
		out.Containers[i] = model.DockerContainer{ID: r.ID, Name: r.Name, Image: r.Image, State: r.State, Health: r.Health, Created: r.Created, Started: r.Started}
	}
	return out
}
