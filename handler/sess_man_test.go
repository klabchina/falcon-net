package handler

import (
	"falcon-net/sess"
	"github.com/stretchr/testify/assert"
	"net"
	"testing"
)

func TestSetAgent(t *testing.T) {
	InitSessionMan()
	SessionMan.RegisterSession("10.0.1.100", 100, &FalconSession{attributes: map[string]interface{}{AttrPlayerId: 100}})
	agent := SessionMan.GetSessionByPlayer(100)
	assert.NotNil(t, agent)
}

func TestGetAgentByRemote(t *testing.T) {
	InitSessionMan()
	agent := SessionMan.GetSessionByRemote("10.0.1.100")
	assert.Nil(t, agent)
	SessionMan.RegisterSession("10.0.1.100", 100, &FalconSession{attributes: map[string]interface{}{AttrPlayerId: 100}})
	agent = SessionMan.GetSessionByRemote("10.0.1.100")
	assert.NotNil(t, agent)
}

func TestClose(t *testing.T) {
	agent := NewSession()
	err := agent.Close()
	assert.Nil(t, err)
	assert.Empty(t, agent.(*FalconSession).connMap)
	err = agent.Close()
	assert.NotNil(t, err)
	agent = NewSession()
	agent.SetConn(sess.TCPChannel, &net.TCPConn{})
	assert.True(t, len(agent.(*FalconSession).connMap) >= 1)
	agent.Close()
	assert.True(t, len(agent.(*FalconSession).connMap) == 0)
}

func TestSetAttribute(t *testing.T) {
	agent := NewSession()
	agent.SetAttribute("playerId", uint64(100))
	agent.SetAttribute("roomId", uint64(200))
	playerId := agent.GetAttribute("playerId").(uint64)
	roomId := agent.GetAttribute("roomId").(uint64)
	assert.Equal(t, uint64(200), roomId)
	assert.Equal(t, uint64(100), playerId)
}

func TestGetAttribute(t *testing.T) {
	agent := NewSession()
	playerId := agent.GetAttribute("playerId")
	assert.Nil(t, playerId)
	agent.SetAttribute("playerId", uint64(100))
	playerId = agent.GetAttribute("playerId").(uint64)
	assert.Equal(t, uint64(100), playerId)
}

func TestPlayerID(t *testing.T) {
	agent := NewSession()
	agent.SetAttribute(AttrPlayerId, uint64(100))
	assert.Equal(t, uint64(100), agent.PlayerID())
}

func TestIsAnonymous(t *testing.T) {
	agent := NewSession()
	assert.True(t, agent.IsAnonymous())
	agent.SetAttribute(AttrPlayerId, uint64(100))
	assert.False(t, agent.IsAnonymous())
}

func TestOnReq(t *testing.T) {
	agent := NewSession()
	err := agent.OnReq(&sess.Req{Payload: []byte{0}, Conn: &net.TCPConn{}, C: nil})
	assert.Nil(t, err)
	req := <-agent.(*FalconSession).inQ
	assert.NotNil(t, req)
	assert.Equal(t, []byte{0}, req.Payload)
	agent.Close()
	err = agent.OnReq(&sess.Req{Payload: []byte{1}, Conn: &net.TCPConn{}, C: nil})
	assert.NotNil(t, err)
}
