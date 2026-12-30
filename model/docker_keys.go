package model

import (
	"bytes"
	"encoding/json"
	"io"
)

// Transport only. Never decode both vocabularies into the same model.
type shortDockerRow struct {
	Compose  *bool           `json:"o"`
	Crash    bool            `json:"x"`
	Restarts string          `json:"r"`
	Mode     string          `json:"m"`
	Ports    json.RawMessage `json:"p"`
	Created  int64           `json:"c"`
	Started  int64           `json:"t"`
	ID       string          `json:"i"`
	Name     string          `json:"n"`
	Image    string          `json:"g"`
	State    string          `json:"s"`
	Health   string          `json:"h"`
}

func strictDockerJSON(data []byte, dst any) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(dst) == nil && d.Decode(new(any)) == io.EOF
}
func expandDockerRows(rows []shortDockerRow) ([]DockerContainer, bool) {
	if rows == nil {
		return nil, true
	}
	if len(rows) > 512 {
		return nil, false
	}
	result := make([]DockerContainer, len(rows))
	for i, r := range rows {
		c := DockerContainer{ID: r.ID, Name: r.Name, Image: r.Image, State: r.State, Health: r.Health, Mode: r.Mode, Created: r.Created, Started: r.Started, Crash: r.Crash}
		if r.Compose != nil {
			idx := 0
			if *r.Compose {
				idx = 1
			}
			c.Compose = &dockerOrigins[idx]
		}
		if len(r.Restarts) <= 192 {
			c.Restarts = r.Restarts
		}
		if len(r.Ports) > 0 {
			if string(r.Ports) == `"limit"` {
				c.Ports = `"limit"`
			} else {
				type entry struct {
					IP          string `json:"a"`
					PublicPort  uint16 `json:"u"`
					PrivatePort uint16 `json:"d"`
					Type        string `json:"y"`
				}
				var ports []entry
				if len(r.Ports) > 16<<10 || !strictDockerJSON(r.Ports, &ports) || ports == nil || len(ports) > 64 {
					return nil, false
				}
				canonical := make([]dockerBinding, len(ports))
				for j, p := range ports {
					canonical[j] = dockerBinding(p)
				}
				c.Ports = validatedBindings(canonical)
				if c.Ports == "" {
					return nil, false
				}
			}
		}
		result[i] = c
	}
	return result, true
}
func (p *dockerPatch) decode(data []byte, short bool) bool {
	if !short {
		return json.Unmarshal(data, p) == nil
	}
	var frame struct {
		Epoch   uint64                `json:"e"`
		Sampled int64                 `json:"l"`
		Edit    map[string]dockerEdit `json:"j"`
		Full    []shortDockerRow      `json:"f"`
		Upsert  []shortDockerRow      `json:"u"`
		Remove  []string              `json:"d"`
	}
	if !strictDockerJSON(data, &frame) {
		return false
	}
	full, ok := expandDockerRows(frame.Full)
	if !ok {
		return false
	}
	upsert, ok := expandDockerRows(frame.Upsert)
	if !ok {
		return false
	}
	*p = dockerPatch{Epoch: frame.Epoch, Sampled: frame.Sampled, Edit: frame.Edit, Full: full, Upsert: upsert, Remove: frame.Remove}
	return true
}
