package handler

import (
	"falcon-net/agent"
	proto2 "falcon-net/proto"
	"github.com/golang/protobuf/proto"
	"sync"
)

type handlerFunc func(uint8, proto.Message, *Req, agent.Agent) error

var handlerMap map[uint8]handlerFunc
var lock sync.RWMutex

func registerHandler(msgId uint8, handler handlerFunc) {
	lock.Lock()
	defer lock.Unlock()
	if handlerMap == nil {
		handlerMap = make(map[uint8]handlerFunc)
	}
	handlerMap[msgId] = handler
}

func GetHandler(msgId uint8) handlerFunc {
	lock.RLock()
	defer lock.RUnlock()
	return handlerMap[msgId]
}

func InitHandlers() {
	registerHandler(uint8(proto2.ProtoSeq_Connect_C2S), connectHandler)
	registerHandler(uint8(proto2.ProtoSeq_Heartbeat_C2S), heartbeatHandler)
}
