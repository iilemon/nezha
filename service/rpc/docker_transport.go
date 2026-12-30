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
const dockerReportV1 = 0x444f4301
const dockerDeltaCapability = "nezha-docker-delta"
const dockerReportV2 = 0x444f4302

// Unary replies advertise the V2 reader's capabilities. Only explicit,
// unambiguous stream metadata enables management or changes the wire format.
func dockerFeature(ctx context.Context, key, version string) bool {
	values := metadata.ValueFromIncomingContext(ctx, key)
	return len(values) == 1 && values[0] == version
}

func dockerVersion(ctx context.Context) dockerProtocol {
	if singleton.Conf == nil || !dockerFeature(ctx, dockerCapability, "1") {
		return noDocker
	}
	if dockerFeature(ctx, dockerDeltaCapability, "2") {
		return inventoryV2
	}
	return inventoryV1
}

func dockerHeader(ctx context.Context) metadata.MD {
	version := dockerVersion(ctx)
	if version == noDocker {
		return nil
	}
	md := metadata.Pairs(dockerCapability, "1")
	if version == inventoryV2 {
		md.Set(dockerDeltaCapability, "2")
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
	}
	return md
}

func offerDocker(c context.Context) {
	if header := dockerHeader(c); header != nil {
		_ = grpc.SetHeader(c, header)
	}
}

type dockerProtocol uint8

const (
	noDocker dockerProtocol = iota
	inventoryV1
	inventoryV2
)

func bindDocker(server *model.Server, stream pb.NezhaService_RequestTaskServer) dockerProtocol {
	ctx := stream.Context()
	version := dockerVersion(ctx)
	if version != noDocker {
		server.EnableDockerStream(stream, version == inventoryV2, dockerFeature(ctx, "nezha-docker-control", "1"), dockerFeature(ctx, "nezha-docker-keys", "1"))
	}
	return version
}

// This adapter only observes results unclaimed by native tasks, MCP and
// service monitoring. Stream identity and owner are checked by the model.
func (protocol dockerProtocol) observe(server *model.Server, stream pb.NezhaService_RequestTaskServer, r *pb.TaskResult) {
	switch protocol {
	case inventoryV1:
		if r.GetType() == dockerReportV1 {
			server.ReportDocker(stream, r.GetSuccessful(), r.GetData(), time.Now())
		}
	case inventoryV2:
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
}
