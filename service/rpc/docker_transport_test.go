package rpc

import (
	"testing"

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

	if !dockerRequested(ctx) || !dockerDeltaRequested(ctx) {
		t.Fatal("lost negotiation")
	}
	if dockerRequested(t.Context()) {
		t.Fatal("native peer")
	}
	v.Append(dockerCapability, "1")
	if dockerRequested(metadata.NewIncomingContext(t.Context(), v)) {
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
