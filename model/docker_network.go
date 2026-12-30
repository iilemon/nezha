package model

import (
	"encoding/json"
	"net/netip"
	"strconv"
	"strings"
)

// Comparable, canonical JSON for immutable snapshots and compact patches.
// Never retain untrusted raw objects, including extra fields in port entries.
type DockerPorts string

func (p DockerPorts) MarshalJSON() ([]byte, error) { return []byte(p), nil }
func (p *DockerPorts) UnmarshalJSON(data []byte) error {
	*p = ""
	if len(data) > 16<<10 || string(data) == `"limit"` {
		*p = `"limit"`
		return nil
	}
	var ports []struct {
		IP          string `json:",omitempty"`
		PublicPort  uint16 `json:",omitempty"`
		PrivatePort uint16
		Type        string
	}
	if json.Unmarshal(data, &ports) != nil || ports == nil {
		return nil
	}
	if len(ports) > 64 {
		*p = `"limit"`
		return nil
	}
	for _, b := range ports {
		if b.PrivatePort == 0 || (b.Type != "tcp" && b.Type != "udp" && b.Type != "sctp") {
			return nil
		}
		if b.IP != "" {
			addr, err := netip.ParseAddr(b.IP)
			if err != nil || addr.Zone() != "" || b.PublicPort == 0 {
				return nil
			}
		}
	}
	raw, _ := json.Marshal(ports)
	*p = DockerPorts(raw)
	return nil
}

// NetworkSummary only derives categories and counts from validated data.
// The public projection must never inherit a sender-provided summary.
func (r DockerContainer) NetworkSummary() (string, string) {
	mode := r.Mode
	switch mode {
	case "", "host", "none", "default", "bridge":
	default:
		if strings.HasPrefix(mode, "container:") {
			mode = "shared"
		} else {
			mode = "custom"
		}
	}
	switch r.Ports {
	case "":
		return mode, ""
	case `"limit"`:
		return mode, "limit"
	default:
		return mode, strconv.Itoa(strings.Count(string(r.Ports), `"PublicPort":`))
	}
}
