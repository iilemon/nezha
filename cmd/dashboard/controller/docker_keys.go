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
		var k byte
		switch string(raw[start:i]) {
		case "compose":
			k = 'o'
		case "network_mode":
			k = 'm'
		case "ports":
			k = 'p'
		case "created":
			k = 'c'
		case "started":
			k = 't'
		case "id":
			k = 'i'
		case "name":
			k = 'n'
		case "image":
			k = 'g'
		case "state":
			k = 's'
		case "health":
			k = 'h'
		case "network":
			k = 'w'
		case "published":
			k = 'b'
		case "IP":
			k = 'a'
		case "PublicPort":
			k = 'u'
		case "PrivatePort":
			k = 'd'
		case "Type":
			k = 'y'
		case "manage":
			k = 'm'
		case "summary":
			k = 's'
		case "server_time":
			k = 't'
		case "base":
			k = 'b'
		case "edits":
			k = 'e'
		case "removed":
			k = 'r'
		case "keep":
			k = 'k'
		case "version":
			k = 'v'
		case "unchanged":
			k = 'u'
		case "polling":
			k = 'p'
		case "status":
			k = 'q'
		case "updated_at":
			k = 'a'
		case "containers":
			k = 'c'
		case "changes":
			k = 'h'
		case "kind":
			k = 'k'
		case "at":
			k = 'a'
		case "disabled":
			k = 'd'
		case "nodes":
			k = 'z'
		case "next":
			k = 'x'
		default:
			continue
		}
		dst = append(dst, raw[last:start]...)
		dst = append(dst, k)
		last = i
	}
	return append(dst, raw[last:]...)
}
