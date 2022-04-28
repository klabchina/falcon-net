package model

import (
	"falcon-net/sess"
	"sync"
)

type Result struct {
	PlayerId uint64
	Win      bool
}

type Player struct {
	Id                uint64
	Idx               int
	IsReady           bool
	IsOnline          bool
	LoadingProgress   int32
	LastHeartbeatTime int64
	SendFrameCount    uint32
	LastInput         []*InputCMD
	Session           sess.ISession
	Result            *Result
	Position          string
	Rotation          string
	CurrAction        int32
}

var PlayerMan *PlayerManager = &PlayerManager{players: make(map[uint64]*Player)}

type PlayerManager struct {
	lock    sync.RWMutex
	players map[uint64]*Player
}

func (m *PlayerManager) GetPlayer(id uint64) *Player {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.players[id]
}

func (m *PlayerManager) SetPlayer(id uint64, player *Player) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.players[id] = player
}

func (m *PlayerManager) DelPlayer(id uint64) {
	m.lock.Lock()
	defer m.lock.Unlock()
	delete(m.players, id)
}
