package handler

import (
	"falcon-net/agent"
	"falcon-net/model"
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
	registerHandler(uint8(proto2.ProtoSeq_LeaveRoom_C2S), leaveRoomHandler)
}

func createRoomDTO(r *model.Room) *proto2.RoomDTO {
	roomDTO := &proto2.RoomDTO{}
	roomDTO.Id = r.RoomID
	roomDTO.Name = r.Name
	roomDTO.RandomSeed = r.Game.GetRandSeed()
	roomDTO.MaxPlayer = model.MaxPlayer
	for _, player := range r.Game.GetPlayers() {
		playerDTO := &proto2.PlayerDTO{PlayerId: player.Id, Process: player.LoadingProgress, SeatIndex: int32(player.Idx), IsReady: player.IsReady}
		roomDTO.Players = append(roomDTO.Players, playerDTO)
	}
	return roomDTO
}
