package handler

import (
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestSetAgent(t *testing.T) {
	InitAgentMan()
	AgentMan.SetAgent("10.0.1.100", 100, &FalconAgent{attributes: map[string]interface{}{AttrPlayerId: 100}})
	agent := AgentMan.GetAgentByPlayer(100)
	assert.NotNil(t, agent)
}

func TestGetAgentByRemote(t *testing.T) {
	InitAgentMan()
	agent := AgentMan.GetAgentByRemote("10.0.1.100")
	assert.Nil(t, agent)
	AgentMan.SetAgent("10.0.1.100", 100, &FalconAgent{attributes: map[string]interface{}{AttrPlayerId: 100}})
	agent = AgentMan.GetAgentByRemote("10.0.1.100")
	assert.NotNil(t, agent)
}
