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

	if !dockerNegotiated(ctx) {
		t.Fatal("lost negotiation")
	}
	if dockerNegotiated(t.Context()) {
		t.Fatal("native peer")
	}
	v.Append(dockerCapability, "1")
	if dockerNegotiated(metadata.NewIncomingContext(t.Context(), v)) {
		t.Fatal("ambiguous request")
	}
	seen := map[uint64]bool{}
	if model.IsMCPRPCResult(model.TaskTypeKeepalive) || model.IsServiceSentinelNeeded(model.TaskTypeKeepalive) {
		t.Fatal("native heartbeat was claimed by another dispatcher")
	}
	for _, kind := range []uint64{dockerReportV2, singleton.DockerControlType} {
		if seen[kind] || kind <= model.TaskTypeUpgradeFromDashboard || kind == model.TaskTypeKeepalive || model.IsMCPRPCResult(kind) || model.IsServiceSentinelNeeded(kind) {
			t.Fatalf("upstream collision: %d", kind)
		}
		seen[kind] = true
	}
	dockerProtocol(false).observe(nil, nil, &pb.TaskResult{Type: singleton.DockerControlType})
	for _, kind := range []uint64{model.TaskTypeCommand, model.TaskTypeExec, model.TaskTypeHTTPGet, 999, 0x444f4301} {
		// No model access is allowed on unrecognized/native tasks.
		for _, proto := range []dockerProtocol{false, true} {
			proto.observe(nil, nil, &pb.TaskResult{Type: kind})
		}
	}
	dockerProtocol(false).observe(nil, nil, &pb.TaskResult{Type: dockerReportV2})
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
		{"discovery-only", nil, false, false, false},
		{"missing-delta-with-options", []string{"nezha-docker-keys", "1", "nezha-docker-control", "1"}, false, false, false},
		{"explicit", []string{dockerDeltaCapability, "2", "nezha-docker-keys", "1", "nezha-docker-control", "1"}, true, true, true},
		{"reconnected", []string{dockerDeltaCapability, "2"}, true, false, false},
		{"duplicate-control", []string{dockerDeltaCapability, "2", "nezha-docker-control", "1", "nezha-docker-control", "1", "nezha-docker-keys", "1"}, true, false, true},
		{"unsupported-keys", []string{dockerDeltaCapability, "2", "nezha-docker-keys", "9", "nezha-docker-control", "1"}, true, true, false},
		{"duplicate-delta", []string{dockerDeltaCapability, "2", dockerDeltaCapability, "2"}, false, false, false},
		{"unknown-delta", []string{dockerDeltaCapability, "3", "nezha-docker-control", "1"}, false, false, false},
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
			if !tt.protocol {
				tt.protocol.observe(node, stream, &pb.TaskResult{Type: dockerReportV2, Id: 1, Successful: true, Data: `{"full":[]}`})
				if len(header) != 0 || node.DockerInventory(time.Now()).Status != "unavailable" || node.GetTaskStream() != stream {
					t.Fatal("unnegotiated stream must remain native")
				}
			} else {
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
