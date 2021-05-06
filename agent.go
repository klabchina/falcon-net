package main

import (
	"falcon-net/msg"
	"fmt"
	"github.com/golang/protobuf/proto"
	log "github.com/sirupsen/logrus"
	"net"
	"sync"
)

type NetChannel int

const (
	TCPChannel NetChannel = iota
	KCPChannel
	UDPChannel
	QUICChannel
)

type agentManage struct {
	agents map[string]*playerAgent
	conns  map[string]uint64
	lock   sync.Mutex
}

var agentMan *agentManage

type playerAgent struct {
	playerId  uint64
	die       chan struct{}
	in        chan *req
	tcpConn   net.Conn
	kcpConn   net.Conn
	udpConn   net.Conn
	anonymous bool
}

func (a *playerAgent) run() {
	for {
		select {
		case req, ok := <-a.in:
			if !ok {
				return
			}
			err := a.handleReq(req)
			if err != nil {
				return
			}
		case <-a.die:
			return
		}
	}
}

func (a *playerAgent) handleReq(req *req) error {
	message := msg.Decode(req.payload)
	handler := getHandler(message.MsgId)
	if handler == nil {
		log.Errorf("msg id:%d has not corresponding handler", message.MsgId)
		return fmt.Errorf("msg id:%d has not corresponding handler", message.MsgId)
	}
	return handler(message.MsgId, message.PbMsg)
}

func (a *playerAgent) writeMsg(pbMsg proto.Message, channel NetChannel) error {
	conn := a.tcpConn
	switch channel {
	case TCPChannel:
		conn = a.tcpConn
	case KCPChannel:
		conn = a.kcpConn
	case UDPChannel:
		conn = a.udpConn
	default:
		conn = a.tcpConn
	}
	_, err := conn.Write(msg.Encode(pbMsg))
	return err
}

func (a *playerAgent) writeMsgByReqConn(pbMsg proto.Message, conn net.Conn) error {
	_, err := conn.Write(msg.Encode(pbMsg))
	return err
}

func initAgentMan() {
	agentMan = new(agentManage)
	agentMan.agents = make(map[string]*playerAgent)
	agentMan.conns = make(map[string]uint64)
}

func getAgentByRemote(remoteAddr string) *playerAgent {
	return nil
}

func getAgentByPlayer(playerId uint64) *playerAgent {
	return nil
}
