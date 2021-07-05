package model

import (
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestPlayerJoin(t *testing.T) {
	session := NewFakeSession()
	session.SetAttribute("playerID", uint64(1))
	room := NewRoom("test room", session, 20)
	assert.NotNil(t, room)
	room.playerJoin(session)
	assert.Equal(t, 1, len(room.players))
}

func TestLeaveRoom(t *testing.T) {
	session := NewFakeSession()
	session.SetAttribute("playerID", uint64(2))
	room := NewRoom("test room", session, 20)
	assert.NotNil(t, room)
	room.playerJoin(session)
	_, ok := room.leaveRoom(1)
	assert.False(t, ok)
	_, ok = room.leaveRoom(2)
	assert.True(t, ok)
}
