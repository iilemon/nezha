package model

import (
	"encoding/json"
	"net/netip"
)

// Comparable, canonical JSON for immutable snapshots and compact patches.
// Never retain untrusted raw objects, including extra fields in port entries.
type DockerPorts string

func (p DockerPorts) MarshalJSON() ([]byte, error) { return []byte(p), nil }

type dockerBinding struct {
	IP          string `json:",omitempty"`
	PublicPort  uint16 `json:",omitempty"`
	PrivatePort uint16
	Type        string
}

func validatedBindings(data []byte) DockerPorts {
	if string(data) == `"limit"` {
		return `"limit"`
	}
	var ports []struct {
		IP          string `json:"a"`
		PublicPort  uint16 `json:"u"`
		PrivatePort uint16 `json:"d"`
		Type        string `json:"y"`
	}
	if len(data) > 16<<10 || !strictDockerJSON(data, &ports) || ports == nil || len(ports) > 64 {
		return ""
	}
	canonical := make([]dockerBinding, len(ports))
	for i, b := range ports {
		canonical[i] = dockerBinding(b)
		if b.PrivatePort == 0 || (b.Type != "tcp" && b.Type != "udp" && b.Type != "sctp") {
			return ""
		}
		if b.IP != "" {
			addr, err := netip.ParseAddr(b.IP)
			if err != nil || addr.Zone() != "" || b.PublicPort == 0 {
				return ""
			}
		}
	}
	raw, _ := json.Marshal(canonical)
	return DockerPorts(raw)
}
