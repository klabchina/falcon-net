package handler

import (
	proto2 "falcon-net/proto"
	"falcon-net/sess"
	"sync"

	"github.com/golang/protobuf/proto"
)

type handlerFunc func(uint8, proto.Message, *sess.Req, sess.ISession) error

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

func getHandler(msgId uint8) handlerFunc {
	lock.RLock()
	defer lock.RUnlock()
	return handlerMap[msgId]
}

func InitHandlers() {
	registerHandler(uint8(proto2.ProtoSeq_Connect_C2S), connectHandler)
	registerHandler(uint8(proto2.ProtoSeq_Heartbeat_C2S), heartbeatHandler)
	registerHandler(uint8(proto2.ProtoSeq_CreateRoom_C2S), createRoomHandler)
	registerHandler(uint8(proto2.ProtoSeq_JoinRoom_C2S), joinRoomHandler)
	registerHandler(uint8(proto2.ProtoSeq_ChangeRoomInfo_C2S), changeRoomInfoHandler)
	registerHandler(uint8(proto2.ProtoSeq_GetRoomList_C2S), getRoomListHandler)
	registerHandler(uint8(proto2.ProtoSeq_LeaveRoom_C2S), leaveRoomHandler)
	registerHandler(uint8(proto2.ProtoSeq_Input_C2S), inputCMDHandler)
	registerHandler(uint8(proto2.ProtoSeq_Ready_C2S), ready)
	registerHandler(uint8(proto2.ProtoSeq_Progress_C2S), process)
	registerHandler(uint8(proto2.ProtoSeq_SyncFrame_C2S), syncFrames)
	registerHandler(uint8(proto2.ProtoSeq_Result_C2S), doResult)
	registerHandler(uint8(proto2.ProtoSeq_GameSnapShot_C2S), saveSnapShot)
	registerHandler(uint8(proto2.ProtoSeq_SyncPlayerAttr_C2S), syncPlayerAttr)
}
