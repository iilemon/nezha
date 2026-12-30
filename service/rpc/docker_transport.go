package rpc

import (
	"context"
	"time"

	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
	"github.com/nezhahq/nezha/service/singleton"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const dockerCapability = "nezha-docker-discovery"
const dockerDeltaCapability = "nezha-docker-delta"
const dockerReportV2 = 0x444f4302

// Unary replies advertise the V2 reader's capabilities. Only explicit,
// unambiguous stream metadata enables management or changes the wire format.
func dockerFeature(ctx context.Context, key, version string) bool {
	values := metadata.ValueFromIncomingContext(ctx, key)
	return len(values) == 1 && values[0] == version
}

func dockerNegotiated(ctx context.Context) bool {
	return singleton.Conf != nil && dockerFeature(ctx, dockerCapability, "1") && dockerFeature(ctx, dockerDeltaCapability, "2")
}

func dockerHeader(ctx context.Context) metadata.MD {
	if !dockerNegotiated(ctx) {
		return nil
	}
	md := metadata.Pairs(dockerCapability, "1", dockerDeltaCapability, "2")
	if dockerFeature(ctx, "nezha-docker-keys", "1") {
		md.Set("nezha-docker-keys", "1")
	}
	for _, feature := range []string{"compact", "network", "alerts", "control", "signals", "time-edit"} {
		key := "nezha-docker-" + feature
		if requested := metadata.ValueFromIncomingContext(ctx, key); len(requested) == 0 || len(requested) == 1 && requested[0] == "1" {
			md.Set(key, "1")
		}
	}
	if len(md.Get("nezha-docker-compact")) == 0 || len(md.Get("nezha-docker-signals")) == 0 {
		md.Delete("nezha-docker-time-edit")
	}
	return md
}

func offerDocker(c context.Context) {
	if header := dockerHeader(c); header != nil {
		_ = grpc.SetHeader(c, header)
	}
}

type dockerProtocol bool

func bindDocker(server *model.Server, stream pb.NezhaService_RequestTaskServer) dockerProtocol {
	ctx := stream.Context()
	if !dockerNegotiated(ctx) {
		return false
	}
	server.EnableDockerStream(stream, dockerFeature(ctx, "nezha-docker-control", "1"), dockerFeature(ctx, "nezha-docker-keys", "1"))
	return true
}

// This adapter only observes results unclaimed by native tasks, MCP and
// service monitoring. Stream identity and owner are checked by the model.
func (protocol dockerProtocol) observe(server *model.Server, stream pb.NezhaService_RequestTaskServer, r *pb.TaskResult) {
	if !protocol {
		return
	}
	switch r.GetType() {
	case singleton.DockerControlType:
		if r.GetId() == 0 && server.CurrentDockerStream(stream) {
			singleton.DockerResult(server, r.GetData())
		}
	case model.TaskTypeKeepalive, dockerReportV2:
		if server.ReceiveDocker(stream, r, time.Now()) {
			// A dropped request is retried on the next mismatched heartbeat.
			_ = server.QueueTask(&pb.Task{Type: dockerReportV2})
		}
	}
}
