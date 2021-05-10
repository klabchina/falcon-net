package main

import (
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestSetAgent(t *testing.T) {
	initAgentMan()
	agentMan.setAgent("10.0.1.100", 100, &playerAgent{playerId: 100})
	agent := agentMan.getAgentByPlayer(100)
	assert.NotNil(t, agent)
}

func TestGetAgentByRemote(t *testing.T) {
	initAgentMan()
	agent := agentMan.getAgentByRemote("10.0.1.100")
	assert.Nil(t, agent)
	agentMan.setAgent("10.0.1.100", 100, &playerAgent{playerId: 100})
	agent = agentMan.getAgentByRemote("10.0.1.100")
	assert.NotNil(t, agent)
}
