package handler

import (
	"falcon-net/agent"
	proto2 "falcon-net/proto"
	"github.com/golang/protobuf/proto"
)

func connectHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	return agent.WriteMsgByReqConn(
		uint8(proto2.ProtoSeq_Connect_S2C),
		&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
		req.Conn)
}

func heartbeatHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
}
