package agent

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

type AgentManage struct {
	agents map[uint64]*PlayerAgent
	conns  map[string]uint64
	lock   sync.Mutex
}

var AgentMan *AgentManage

type PlayerAgent struct {
	PlayerId  uint64
	Die       chan struct{}
	DieOnce   sync.Once
	In        chan *Req
	TcpConn   net.Conn
	KcpConn   net.Conn
	UdpConn   net.Conn
	CurConn   net.Conn
	Anonymous bool
}

func (a *PlayerAgent) Run() {
	defer func() {
		a.close()
	}()
	for {
		select {
		case req, ok := <-a.In:
			if !ok {
				return
			}
			err := a.handleReq(req)
			if err != nil {
				return
			}
		case <-a.Die:
			return
		}
	}
}

func (a *PlayerAgent) handleReq(req *Req) error {
	message, err := msg.MsgCoder.Decode(req.Payload)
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

func (a *PlayerAgent) writeMsg(msgId uint8, pbMsg proto.Message, channel NetChannel) error {
	conn := a.TcpConn
	switch channel {
	case TCPChannel:
		conn = a.TcpConn
	case KCPChannel:
		conn = a.KcpConn
	case UDPChannel:
		conn = a.UdpConn
	default:
		conn = a.TcpConn
	}
	payload, err := msg.MsgCoder.Encode(msgId, pbMsg)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (a *PlayerAgent) writeMsgByReqConn(msgId uint8, pbMsg proto.Message, conn net.Conn) error {
	payload, err := msg.MsgCoder.Encode(msgId, pbMsg)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (a *PlayerAgent) close() error {
	var once bool
	a.DieOnce.Do(func() {
		once = true
	})
	if once {
		if a.TcpConn != nil {
			a.TcpConn.Close()
		}
		if a.KcpConn != nil {
			a.KcpConn.Close()
		}
		if a.UdpConn != nil {
			a.UdpConn.Close()
		}
		return nil
	} else {
		return errors.New("agent has already closed")
	}
}

func InitAgentMan() {
	AgentMan = &AgentManage{
		agents: make(map[uint64]*PlayerAgent),
		conns:  make(map[string]uint64),
	}
}

func (am *AgentManage) GetAgentByRemote(remoteAddr string) *PlayerAgent {
	am.lock.Lock()
	defer am.lock.Unlock()
	playerId := am.conns[remoteAddr]
	if playerId == 0 {
		return nil
	} else {
		return am.agents[playerId]
	}
}

func (am *AgentManage) GetAgentByPlayer(playerId uint64) *PlayerAgent {
	am.lock.Lock()
	defer am.lock.Unlock()
	return am.agents[playerId]
}

func (am *AgentManage) SetAgent(remoteAddr string, playerId uint64, agent *PlayerAgent) {
	am.lock.Lock()
	defer am.lock.Unlock()
	am.conns[remoteAddr] = playerId
	am.agents[playerId] = agent
}
