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

func dockerDeltaRequested(ctx context.Context) bool {
	values := metadata.ValueFromIncomingContext(ctx, dockerDeltaCapability)
	return len(values) == 1 && values[0] == "2"
}

func dockerRequested(ctx context.Context) bool {
	values := metadata.ValueFromIncomingContext(ctx, dockerCapability)
	return len(values) == 1 && values[0] == "1" && singleton.Conf != nil
}

func dockerKeysRequested(ctx context.Context) bool {
	keys := metadata.ValueFromIncomingContext(ctx, "nezha-docker-keys")
	return len(keys) == 1 && keys[0] == "1"
}
func offerDocker(c context.Context) {
	if dockerRequested(c) {
		// Header delivery is optional. Old peers continue ordinary monitoring.
		md := metadata.Pairs(dockerCapability, "1")
		if dockerDeltaRequested(c) {
			md.Set(dockerDeltaCapability, "2")
			if dockerKeysRequested(c) {
				md.Set("nezha-docker-keys", "1")
			}
			md.Set("nezha-docker-compact", "1")
			md.Set("nezha-docker-network", "1")
			md.Set("nezha-docker-alerts", "1")
			md.Set("nezha-docker-control", "1")
			md.Set("nezha-docker-signals", "1")
			md.Set("nezha-docker-time-edit", "1")
		}
		_ = grpc.SetHeader(c, md)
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
	if !dockerRequested(ctx) {
		return noDocker
	}
	delta := dockerDeltaRequested(ctx)
	ops := metadata.ValueFromIncomingContext(ctx, "nezha-docker-control")
	server.EnableDockerStream(stream, delta, len(ops) == 1 && ops[0] == "1", dockerKeysRequested(ctx))
	if delta {
		return inventoryV2
	}
	return inventoryV1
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
