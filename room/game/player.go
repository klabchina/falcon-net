package game

import (
	"falcon-net/agent"
)

type Player struct {
	Id                uint64
	Idx               int
	IsReady           bool
	IsOnline          bool
	LoadingProgress   int32
	LastHeartbeatTime int64
	SendFrameCount    uint32
	PlayerAgent       *agent.PlayerAgent
}
