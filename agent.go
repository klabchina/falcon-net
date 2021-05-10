package main

import (
	"falcon-net/msg"
	"fmt"
	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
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
	agents map[uint64]*playerAgent
	conns  map[string]uint64
	lock   sync.Mutex
}

var agentMan *agentManage

type playerAgent struct {
	playerId  uint64
	die       chan struct{}
	dieOnce   sync.Once
	in        chan *req
	tcpConn   net.Conn
	kcpConn   net.Conn
	udpConn   net.Conn
	anonymous bool
}

func (a *playerAgent) run() {
	defer func() {
		a.close()
	}()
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
	message, err := msg.MsgCoder.Decode(req.payload)
	if err != nil {
		log.Errorf("decode request message failed")
		return err
	}
	handler := getHandler(message.MsgId)
	if handler == nil {
		log.Errorf("msg id:%d has not corresponding handler", message.MsgId)
		return fmt.Errorf("msg id:%d has not corresponding handler", message.MsgId)
	}
	return handler(message.MsgId, message.PbMsg, req, a)
}

func (a *playerAgent) writeMsg(msgId uint8, pbMsg proto.Message, channel NetChannel) error {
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
	payload, err := msg.MsgCoder.Encode(msgId, pbMsg)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (a *playerAgent) writeMsgByReqConn(msgId uint8, pbMsg proto.Message, conn net.Conn) error {
	payload, err := msg.MsgCoder.Encode(msgId, pbMsg)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (a *playerAgent) close() error {
	var once bool
	a.dieOnce.Do(func() {
		once = true
	})
	if once {
		if a.tcpConn != nil {
			a.tcpConn.Close()
		}
		if a.kcpConn != nil {
			a.kcpConn.Close()
		}
		if a.udpConn != nil {
			a.udpConn.Close()
		}
		return nil
	} else {
		return errors.New("agent has already closed")
	}
}

func initAgentMan() {
	agentMan = &agentManage{
		agents: make(map[uint64]*playerAgent),
		conns:  make(map[string]uint64),
	}
}

func (am *agentManage) getAgentByRemote(remoteAddr string) *playerAgent {
	am.lock.Lock()
	defer am.lock.Unlock()
	playerId := am.conns[remoteAddr]
	if playerId == 0 {
		return nil
	} else {
		return am.agents[playerId]
	}
}

func (am *agentManage) getAgentByPlayer(playerId uint64) *playerAgent {
	am.lock.Lock()
	defer am.lock.Unlock()
	return am.agents[playerId]
}

func (am *agentManage) setAgent(remoteAddr string, playerId uint64, agent *playerAgent) {
	am.lock.Lock()
	defer am.lock.Unlock()
	am.conns[remoteAddr] = playerId
	am.agents[playerId] = agent
}
