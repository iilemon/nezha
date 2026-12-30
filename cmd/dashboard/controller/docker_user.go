package controller

import (
	"time"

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
	out.Session = v.Session
	out.UpdatedAt = v.UpdatedAt
	out.Version = v.Version
	if version != "" && version == v.Version {
		out.Unchanged = true
		return out
	}
	out.Containers = make([]model.DockerContainer, len(v.Containers))
	for i, r := range v.Containers {
		network, published := r.NetworkSummary()
		out.Containers[i] = model.DockerContainer{Mode: r.Mode, Ports: r.Ports, Network: network, Published: published, ID: r.ID, Name: r.Name, Image: r.Image, State: r.State, Health: r.Health, Created: r.Created, Started: r.Started}
	}
	return out
}

// Project first, then delta-encode in a separate namespace. Never cache a
// probe or reuse the administrator's history in the user tab.
func (p *pageCache) userPage(k pageKey, v model.DockerInventory, probe, patch bool, base string, now time.Time) *model.DockerInventory {
	if !patch || probe || v.Status != "ready" || v.Version == "" {
		out := userSnapshot(v, probe, base)
		if !probe && out.Status == "ready" {
			out.ServerTime = now.Unix()
		}
		return out
	}
	k.tab = true
	out := userSnapshot(v, false, "")
	out.ServerTime = now.Unix()
	p.sync(k, out, base, now)
	return out
}

// This projection has no cursor, identity, history or cache entry.
func publicSnapshot(v model.DockerInventory, probe bool) *model.DockerInventory {
	out := userSnapshot(v, true, "")
	if !probe && out.Status == "ready" {
		var counts [4]int
		for _, r := range v.Containers {
			counts[0]++
			switch r.State {
			case "running":
				counts[1]++
				if r.Health == "unhealthy" {
					counts[3]++
				}
			case "exited":
				counts[2]++
			case "dead", "restarting":
				counts[3]++
			}
		}
		out.Summary = &counts
	}
	return out
}
