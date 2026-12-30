package singleton

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
	"github.com/stretchr/testify/require"
)

func TestDockerControlInFlight(t *testing.T) {
	for _, scenario := range []string{"metadata", "owner", "epoch", "demoted", "stream", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			transfer, cleanup := setupTransferFixture(t)
			t.Cleanup(cleanup)
			replaceUserInfoMapForSecurityTest(t, map[uint64]model.UserInfo{5: {Role: model.RoleAdmin}})
			stream := newCapturedTaskStream()
			s := &model.Server{Common: model.Common{ID: 7, UserID: 8}}
			model.InitServer(s)
			s.SetTaskStream(stream)
			s.EnableDockerStream(stream, true, false)
			replaceServerSharedForSecurityTest(t, s)
			op := DockerOperation{ID: strings.Repeat("a", 64), Name: "app", Action: "restart", Token: strings.Repeat("b", 32)}
			now := time.Now()
			data := `{"full":[{"id":"` + op.ID + `","name":"app","image":"repo","state":"running"}]}`
			s.ReceiveDocker(stream, &pb.TaskResult{Successful: true, Id: 1, Type: 0x444f4302, Data: data}, now)
			operations.Lock()
			operations.plans[s.ID] = dockerTicket{op, 5, 8, ServerControlEpoch(7), s.DockerInventory(now).Session, now.Add(time.Minute)}
			operations.Unlock()
			defer func() { clearPause(7, "app") }()
			type outcome struct {
				reply *DockerReply
				err   error
			}
			done := make(chan outcome, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			go func() {
				r, err := ControlDocker(ctx, 7, 5, op)
				done <- outcome{r, err}
			}()
			var req DockerRequest
			select {
			case task := <-stream.tasks:
				require.NoError(t, json.Unmarshal([]byte(task.Data), &req))
			case <-ctx.Done():
				t.Fatal("task not dispatched")
			}
			switch scenario {
			case "metadata":
				next := &model.Server{Common: s.Common, Name: "renamed"}
				require.True(t, ServerShared.ReplaceMetadata(next))
				s = next
			case "owner":
				s.SetUserID(9)
			case "epoch":
				transfer.mu.Lock()
				transfer.controlEpoch = map[uint64]uint64{7: 1}
				transfer.mu.Unlock()
			case "demoted":
				UserLock.Lock()
				UserInfoMap[5] = model.UserInfo{Role: model.RoleMember}
				UserLock.Unlock()
			case "stream":
				s.SetTaskStream(newCapturedTaskStream())
			case "timeout":
				cancel()
			}
			if scenario != "timeout" {
				DockerResult(s, `{"request":"stale","code":"refused"}`)
				DockerResult(s, `{"request":"`+req.Request+`","code":"done"}`)
				if scenario == "stream" {
					cancel()
				}
			}
			result := <-done
			switch scenario {
			case "metadata":
				require.NoError(t, result.err)
				require.Equal(t, &DockerReply{Code: "done"}, result.reply)
			case "timeout":
				require.NoError(t, result.err)
				require.Equal(t, &DockerReply{Code: "uncertain"}, result.reply)
			default:
				require.NotEqual(t, &DockerReply{Code: "done"}, result.reply)
			}
		})
	}
}
