package handler

import (
	"falcon-net/agent"
	"falcon-net/model"
	proto2 "falcon-net/proto"
	"github.com/golang/protobuf/proto"
	"math/rand"
)

func connectHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	agent.WriteMsgByReqConn(
		uint8(proto2.ProtoSeq_Connect_S2C),
		&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
		req.Conn)
	return nil
}

func createRoomHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	createRoomMsg := msg.(*proto2.CreateRoomMsg_C2S)
	_, err := model.RoomMan.CreateRoom(createRoomMsg.Name, agent, rand.Int31())
	if err != nil {
		agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C), &proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL}, req.Conn)
	} else {
		agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C), &proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok}, req.Conn)
	}
	return nil
}

func joinRoomHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	return nil
}

func heartbeatHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
	return nil
}
