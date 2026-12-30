package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
	"github.com/nezhahq/nezha/service/singleton"
	"google.golang.org/grpc/metadata"
)

func TestDockerProtocolIsolation(t *testing.T) {
	old := singleton.Conf
	defer func() { singleton.Conf = old }()
	singleton.Conf = &singleton.ConfigClass{Config: &model.Config{}}
	v := metadata.Pairs(dockerCapability, "1", dockerDeltaCapability, "2")
	ctx := metadata.NewIncomingContext(t.Context(), v)

	if dockerVersion(ctx) != inventoryV2 {
		t.Fatal("lost negotiation")
	}
	if dockerVersion(t.Context()) != noDocker {
		t.Fatal("native peer")
	}
	v.Append(dockerCapability, "1")
	if dockerVersion(metadata.NewIncomingContext(t.Context(), v)) != noDocker {
		t.Fatal("ambiguous request")
	}
	seen := map[uint64]bool{}
	if model.IsMCPRPCResult(model.TaskTypeKeepalive) || model.IsServiceSentinelNeeded(model.TaskTypeKeepalive) {
		t.Fatal("native heartbeat was claimed by another dispatcher")
	}
	for _, kind := range []uint64{dockerReportV1, dockerReportV2, singleton.DockerControlType} {
		if seen[kind] || kind <= model.TaskTypeUpgradeFromDashboard || kind == model.TaskTypeKeepalive || model.IsMCPRPCResult(kind) || model.IsServiceSentinelNeeded(kind) {
			t.Fatalf("upstream collision: %d", kind)
		}
		seen[kind] = true
	}
	noDocker.observe(nil, nil, &pb.TaskResult{Type: singleton.DockerControlType})
	inventoryV1.observe(nil, nil, &pb.TaskResult{Type: singleton.DockerControlType})
	for _, kind := range []uint64{model.TaskTypeCommand, model.TaskTypeExec, model.TaskTypeHTTPGet, 999} {
		// No model access is allowed on unrecognized/native tasks.
		for _, proto := range []dockerProtocol{noDocker, inventoryV1, inventoryV2} {
			proto.observe(nil, nil, &pb.TaskResult{Type: kind})
		}
	}
	noDocker.observe(nil, nil, &pb.TaskResult{Type: dockerReportV2})
	inventoryV1.observe(nil, nil, &pb.TaskResult{Type: dockerReportV2})
	inventoryV2.observe(nil, nil, &pb.TaskResult{Type: dockerReportV1})
}

type dockerTaskStream struct {
	pb.NezhaService_RequestTaskServer
	ctx context.Context
}

func (s *dockerTaskStream) Context() context.Context { return s.ctx }

func TestDockerIndependentNegotiation(t *testing.T) {
	old := singleton.Conf
	defer func() { singleton.Conf = old }()
	singleton.Conf = &singleton.ConfigClass{Config: &model.Config{}}
	node := new(model.Server)
	model.InitServer(node)
	for _, tt := range []struct {
		name          string
		extra         []string
		protocol      dockerProtocol
		manage, short bool
	}{
		{"legacy", nil, inventoryV1, false, false},
		{"legacy-with-options", []string{"nezha-docker-keys", "1", "nezha-docker-control", "1"}, inventoryV1, false, false},
		{"explicit", []string{dockerDeltaCapability, "2", "nezha-docker-keys", "1", "nezha-docker-control", "1"}, inventoryV2, true, true},
		{"reconnected", []string{dockerDeltaCapability, "2"}, inventoryV2, false, false},
		{"duplicate-control", []string{dockerDeltaCapability, "2", "nezha-docker-control", "1", "nezha-docker-control", "1", "nezha-docker-keys", "1"}, inventoryV2, false, true},
		{"unsupported-keys", []string{dockerDeltaCapability, "2", "nezha-docker-keys", "9", "nezha-docker-control", "1"}, inventoryV2, true, false},
		{"duplicate-delta", []string{dockerDeltaCapability, "2", dockerDeltaCapability, "2"}, inventoryV1, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			md := metadata.Pairs(append([]string{dockerCapability, "1"}, tt.extra...)...)
			ctx := metadata.NewIncomingContext(t.Context(), md)
			header := dockerHeader(ctx)
			if (len(header.Get("nezha-docker-keys")) > 0) != tt.short {
				t.Fatal(header)
			}
			stream := &dockerTaskStream{ctx: ctx}
			node.SetTaskStream(stream)
			if bindDocker(node, stream) != tt.protocol || node.DockerInventory(time.Now()).Manage != tt.manage {
				t.Fatal("unexpected capability")
			}
			if tt.protocol == inventoryV2 {
				frame := `{"full":[]}`
				if tt.short {
					frame = `{"f":[]}`
				}
				if node.ReceiveDocker(stream, &pb.TaskResult{Id: 1, Type: dockerReportV2, Successful: true, Data: frame}, time.Now()) || node.DockerInventory(time.Now()).Status != "ready" {
					t.Fatal("wrong vocabulary")
				}
			}
		})
	}
	header := dockerHeader(metadata.NewIncomingContext(t.Context(), metadata.Pairs(dockerCapability, "1", dockerDeltaCapability, "2", "nezha-docker-signals", "0")))
	if len(header.Get("nezha-docker-time-edit")) != 0 || len(header.Get("nezha-docker-network")) == 0 {
		t.Fatal(header)
	}
}
