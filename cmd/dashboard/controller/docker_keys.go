package controller

import (
	"encoding/json"
	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
)

// Apply only to authorized, already projected reads. The query is an
// explicit per-request opt-in. Errors and the native envelope stay intact.
func dockerRead[T any](fn handlerFunc[T]) gin.HandlerFunc {
	return commonHandler(func(c *gin.Context) (any, error) {
		c.Header("Cache-Control", "private, no-store")
		view, err := fn(c)
		if err != nil {
			return nil, err
		}
		keys := c.QueryArray("keys")
		if len(keys) != 1 || keys[0] != "1" {
			return view, nil
		}
		data, err := json.Marshal(model.CommonResponse[T]{Success: true, Data: view})
		if err != nil {
			return nil, err
		}
		c.Data(200, "application/json; charset=utf-8", dockerKeys(data))
		return nil, errNoop
	})
}

// The aliases are scoped by the containing JSON object. Unknown keys stay
// long so neither clients nor the encoder have to guess at a new field.
var dockerAliases = map[string]byte{
	"compose": 'o', "network_mode": 'm', "ports": 'p', "created": 'c', "started": 't',
	"id": 'i', "name": 'n', "image": 'g', "state": 's', "health": 'h', "network": 'w', "published": 'b',
	"IP": 'a', "PublicPort": 'u', "PrivatePort": 'd', "Type": 'y',
	"manage": 'm', "summary": 's', "server_time": 't', "base": 'b', "edits": 'e', "removed": 'r', "keep": 'k',
	"version": 'v', "unchanged": 'u', "polling": 'p', "status": 'q', "updated_at": 'a',
	"containers": 'c', "changes": 'h', "kind": 'k', "at": 'a', "disabled": 'd', "nodes": 'z', "next": 'x',
}

// Only for compact JSON produced by json.Marshal on our Docker transport
// structs. Work in place on a private buffer, never on a shared snapshot.
// Skip string values (including escaped quotes), IDs used as map keys and
// the existing n/s/h edits. Values, empty vectors and nulls stay untouched.
func dockerKeys(raw []byte) []byte {
	dst := raw[:0]
	last := 0
	for i := 0; i < len(raw); i++ {
		if raw[i] != '"' {
			continue
		}
		start := i + 1
		for i++; i < len(raw) && raw[i] != '"'; i++ {
			if raw[i] == '\\' {
				i++
			}
		}
		if i+1 >= len(raw) || raw[i+1] != ':' || i-start < 2 {
			continue
		}
		k, ok := dockerAliases[string(raw[start:i])]
		if !ok {
			continue
		}
		dst = append(dst, raw[last:start]...)
		dst = append(dst, k)
		last = i
	}
	return append(dst, raw[last:]...)
}
