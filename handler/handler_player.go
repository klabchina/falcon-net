package handler

import (
	"falcon-net/agent"
	proto2 "falcon-net/proto"
	raw_udp "falcon-net/raw-udp"
	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/xtaci/kcp-go"
	"net"
)

func connectHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	connectC2S := msg.(*proto2.ConnectMsg_C2S)
	var playerAgent *PlayerAgent
	var err error
	switch req.Conn.(type) {
	case *kcp.UDPSession:
		playerAgent = AgentMan.GetAgentByPlayer(connectC2S.GetPlayerId())
		if playerAgent != nil {
			playerAgent.KcpConn = req.Conn
		} else {
			err = errors.New("tcp agent is not exist,when binding kcp channel")
		}
	case *raw_udp.RawUDPSession:
		playerAgent = AgentMan.GetAgentByPlayer(connectC2S.GetPlayerId())
		if playerAgent != nil {
			playerAgent.UdpConn = req.Conn
		} else {
			err = errors.New("tcp agent is not exist,when binding raw udp channel")
		}
	case *net.TCPConn:
		playerAgent = agent.(*PlayerAgent)
		playerAgent.PlayerId = connectC2S.PlayerId
		playerAgent.TcpConn = req.Conn
	default:
		err = errors.New("unknown communication channel")
	}
	if err != nil {
		log.Error(err)
		return agent.WriteMsgByReqConn(
			uint8(proto2.ProtoSeq_Connect_S2C),
			&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL},
			req.Conn)
	} else {
		AgentMan.SetAgent(req.Conn.RemoteAddr().String(), connectC2S.PlayerId, playerAgent)
		return agent.WriteMsgByReqConn(
			uint8(proto2.ProtoSeq_Connect_S2C),
			&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
			req.Conn)
	}
}

func heartbeatHandler(msgId uint8, msg proto.Message, req *Req, agent agent.Agent) error {
	return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
}
