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

func connectHandler(_ uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	connectC2S := msg.(*proto2.ConnectMsg_C2S)
	var playerSession sess.ISession
	var err error
	switch req.Conn.(type) {
	case *kcp.UDPSession:
		playerSession = SessionMan.GetSessionByPlayer(connectC2S.GetPlayerId())
		if playerSession != nil {
			err = playerSession.SetConn(sess.KCPChannel, req.Conn)
		} else {
			err = errors.New("tcp agent is not exist,when binding kcp channel")
		}
	case *rawudp.RawUDPSession:
		playerSession = SessionMan.GetSessionByPlayer(connectC2S.GetPlayerId())
		if playerSession != nil {
			err = playerSession.SetConn(sess.UDPChannel, req.Conn)
		} else {
			err = errors.New("tcp agent is not exist,when binding raw udp channel")
		}
	case *net.TCPConn:
		agent.SetAttribute(AttrPlayerId, connectC2S.GetPlayerId())
		err = agent.SetConn(sess.TCPChannel, req.Conn)
		playerSession = agent
	default:
		err = errors.New("unknown communication channel")
	}
	if err == nil {
		SessionMan.RegisterSession(req.Conn.RemoteAddr().String(), connectC2S.PlayerId, playerSession)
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

func heartbeatHandler(_ uint8, _ proto.Message, req *sess.Req, agent sess.ISession) error {
	return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil, req.Conn)
}
