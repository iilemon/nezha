package controller

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nezhahq/nezha/model"
	"github.com/stretchr/testify/require"
)

func TestDockerRuleCompatibility(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 123, time.UTC)
	host := model.AlertRule{Common: model.Common{ID: 1, UpdatedAt: at}, Rules: []*model.Rule{{Type: "cpu"}}}
	docker := model.AlertRule{Common: model.Common{ID: 2, UpdatedAt: at}, Rules: []*model.Rule{{Type: "docker", Docker: &model.DockerCondition{Kind: "missing"}}}}
	native := model.AlertRuleForm{Rules: host.Rules}
	container := model.AlertRuleForm{Rules: docker.Rules}
	require.True(t, compatibleRuleEdit(&host, native, time.Time{}))
	require.False(t, compatibleRuleEdit(&docker, native, time.Time{}))
	require.False(t, compatibleRuleEdit(&host, container, at))
	require.False(t, compatibleRuleEdit(&docker, container, time.Time{}))
	require.False(t, compatibleRuleEdit(&docker, container, at.Add(-time.Nanosecond)))
	require.True(t, compatibleRuleEdit(&docker, container, at))
	rows := []model.AlertRule{host, docker}
	old := ruleSelection{IDs: []uint64{1, 2}}
	require.Error(t, old.validate(rows))
	require.NoError(t, old.validate(rows[:1]))
	old.Revisions = map[uint64]time.Time{1: at, 2: at}
	require.NoError(t, old.validate(rows))
	require.Error(t, old.validate(rows[:1]))
	old.Revisions[2] = at.Add(time.Second)
	require.Error(t, old.validate(rows))
	for _, q := range []string{"", "?docker=0", "?docker=1&docker=1", "?docker=1"} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/"+q, strings.NewReader("[1,2]"))
		require.Equal(t, q == "?docker=1", dockerRuleClient(c))
		var s ruleSelection
		require.Equal(t, q == "?docker=1", s.bind(c) != nil)
	}
}
