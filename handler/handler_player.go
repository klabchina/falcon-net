package handler

import (
	proto2 "falcon-net/proto"
	rawudp "falcon-net/raw-udp"
	"falcon-net/sess"
	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/xtaci/kcp-go"
	"net"
)

func connectHandler(_ uint8, msg proto.Message, req *sess.Req, agent sess.FalconSession) error {
	connectC2S := msg.(*proto2.ConnectMsg_C2S)
	var playerAgent sess.FalconSession
	var err error
	switch req.Conn.(type) {
	case *kcp.UDPSession:
		playerAgent = AgentMan.GetAgentByPlayer(connectC2S.GetPlayerId())
		if playerAgent != nil {
			err = playerAgent.SetConn(sess.KCPChannel, req.Conn)
		} else {
			err = errors.New("tcp agent is not exist,when binding kcp channel")
		}
	case *rawudp.RawUDPSession:
		playerAgent = AgentMan.GetAgentByPlayer(connectC2S.GetPlayerId())
		if playerAgent != nil {
			err = playerAgent.SetConn(sess.UDPChannel, req.Conn)
		} else {
			err = errors.New("tcp agent is not exist,when binding raw udp channel")
		}
	case *net.TCPConn:
		agent.SetAttribute(AttrPlayerId, connectC2S.GetPlayerId())
		err = agent.SetConn(sess.TCPChannel, req.Conn)
		playerAgent = agent
	default:
		err = errors.New("unknown communication channel")
	}
	if err == nil {
		AgentMan.SetAgent(req.Conn.RemoteAddr().String(), connectC2S.PlayerId, playerAgent)
		return agent.WriteMsgByReqConn(
			uint8(proto2.ProtoSeq_Connect_S2C),
			&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
			req.Conn)
	} else {
		log.Info(err)
		return agent.WriteMsgByReqConn(
			uint8(proto2.ProtoSeq_Connect_S2C),
			&proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL},
			req.Conn)
	}
}

func heartbeatHandler(_ uint8, _ proto.Message, req *sess.Req, agent sess.FalconSession) error {
	return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
}
