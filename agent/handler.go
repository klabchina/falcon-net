package agent

import (
	proto2 "falcon-net/proto"
	"falcon-net/room"
	"github.com/golang/protobuf/proto"
	"math/rand"
	"sync"
)

type handlerFunc func(uint8, proto.Message, *Req, *PlayerAgent) error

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

func unRegisterHandler(msgId uint8) {
	lock.Lock()
	defer lock.Unlock()
	delete(handlerMap, msgId)
}

func getHandler(msgId uint8) handlerFunc {
	lock.RLock()
	defer lock.RUnlock()
	return handlerMap[msgId]
}

func connectHandler(msgId uint8, msg proto.Message, req *Req, agent *PlayerAgent) error {
	agent.writeMsgByReqConn(
		uint8(proto2.ProtoSeq_Connect_S2C),
		&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
		req.Conn)
	return nil
}

func createRoomHandler(msgId uint8, msg proto.Message, req *Req, agent *PlayerAgent) error {
	createRoomMsg := msg.(*proto2.CreateRoomMsg_C2S)
	_, err := room.RoomMan.CreateRoom(createRoomMsg.Name, agent, rand.Int31())
	if err != nil {
		agent.writeMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C), &proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL}, req.Conn)
	} else {
		agent.writeMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C), &proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok}, req.Conn)
	}
	return nil
}

func joinRoomHandler(msgId uint8, msg proto.Message, req *Req, agent *PlayerAgent) error {
	return nil
}

func heartbeatHandler(msgId uint8, msg proto.Message, req *Req, agent *PlayerAgent) error {
	agent.writeMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
	return nil
}

func InitHandlers() {
	registerHandler(uint8(proto2.ProtoSeq_Connect_C2S), connectHandler)
	registerHandler(uint8(proto2.ProtoSeq_Heartbeat_C2S), heartbeatHandler)
}
