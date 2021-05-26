package handler

import (
	"falcon-net/msg"
	"falcon-net/sess"
	"fmt"
	"github.com/golang/protobuf/proto"
	"github.com/hashicorp/go-multierror"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"io"
	"net"
	"sync"
)

const (
	AttrPlayerId = "playerID"
	InQueueSize  = 256
)

type AgentManage struct {
	agents map[uint64]sess.FalconSession
	conns  map[string]uint64
	lock   sync.Mutex
}

var AgentMan *AgentManage

type FalconAgent struct {
	lock       sync.RWMutex
	attributes map[string]interface{}
	die        chan struct{}
	dieOnce    sync.Once
	inQ        chan *sess.Req
	connMap    map[sess.NetChannel]net.Conn
}

func (a *FalconAgent) PlayerID() uint64 {
	a.lock.RLock()
	defer a.lock.RUnlock()
	if value, ok := a.attributes[AttrPlayerId]; ok {
		return value.(uint64)
	}
	return 0
}

func (a *FalconAgent) Close() error {
	var once bool
	a.dieOnce.Do(func() {
		//for quit logic main loop
		close(a.die)
		once = true
	})
	if once {
		var result error
		a.lock.Lock()
		defer a.lock.Unlock()
		for channel, conn := range a.connMap {
			if conn != nil {
				if err := conn.Close(); err != nil {
					result = multierror.Append(result, err)
				}
			}
			delete(a.connMap, channel)
		}
		return result
	} else {
		return errors.WithStack(io.ErrClosedPipe)
	}
}

func (a *FalconAgent) Run() {
	for {
		select {
		case req, ok := <-a.inQ:
			if !ok {
				_ = a.Close()
				return
			}
			err := a.handleReq(req)
			if err != nil {
				_ = a.Close()
				log.Errorf("handle request error:%v", err)
				return
			}
		case <-a.die:
			return
		}
	}
}
func (a *FalconAgent) handleReq(req *sess.Req) error {
	message, err := msg.MsgCoder.Decode(req.Payload)
	if err != nil {
		return err
	}
	handler := getHandler(message.MsgId)
	if handler == nil {
		return fmt.Errorf("messagemsg id:%d has not corresponding handler", message.MsgId)
	}
	return handler(message.MsgId, message.PbMsg, req, a)
}

func (a *FalconAgent) WriteMsg(msgId uint8, content proto.Message, channel sess.NetChannel) error {
	a.lock.RLock()
	defer a.lock.RUnlock()
	conn, ok := a.connMap[channel]
	if !ok {
		conn = a.connMap[sess.TCPChannel]
	}
	if conn != nil {
		payload, err := msg.MsgCoder.Encode(msgId, content)
		if err != nil {
			return err
		}
		_, err = conn.Write(payload)
		return err
	}
	return errors.Errorf("don't have channel [%d] conn and tcp conn is not exist too", channel)
}

func (a *FalconAgent) WriteMsgByReqConn(msgId uint8, content proto.Message, conn net.Conn) error {
	payload, err := msg.MsgCoder.Encode(msgId, content)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (a *FalconAgent) SetAttribute(key string, value interface{}) {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.attributes[key] = value
}

func (a *FalconAgent) GetAttribute(key string) interface{} {
	a.lock.RLock()
	defer a.lock.RUnlock()
	return a.attributes[key]
}

func (a *FalconAgent) SetConn(channel sess.NetChannel, conn net.Conn) error {
	a.lock.Lock()
	defer a.lock.Unlock()
	if _, ok := a.connMap[channel]; ok {
		return errors.Errorf("channel [%d] has coressponding connection", channel)
	}
	a.connMap[channel] = conn
	return nil
}

func (a *FalconAgent) OnReq(req *sess.Req) error {
	select {
	case <-a.die:
		return errors.WithStack(io.ErrClosedPipe)
	case a.inQ <- req:
		return nil
	}
}

func (a *FalconAgent) IsAnonymous() bool {
	a.lock.RLock()
	defer a.lock.RUnlock()
	_, ok := a.attributes[AttrPlayerId]
	return !ok
}

func NewAgent() sess.FalconSession {
	agent := FalconAgent{
		inQ:        make(chan *sess.Req, InQueueSize),
		die:        make(chan struct{}),
		attributes: make(map[string]interface{}),
		connMap:    make(map[sess.NetChannel]net.Conn),
	}
	return &agent
}

func InitAgentMan() {
	AgentMan = &AgentManage{
		agents: make(map[uint64]sess.FalconSession),
		conns:  make(map[string]uint64),
	}
}

func (am *AgentManage) GetAgentByRemote(remoteAddr string) sess.FalconSession {
	am.lock.Lock()
	defer am.lock.Unlock()
	playerId := am.conns[remoteAddr]
	if playerId == 0 {
		return nil
	} else {
		return am.agents[playerId]
	}
}

func (am *AgentManage) GetAgentByPlayer(playerId uint64) sess.FalconSession {
	am.lock.Lock()
	defer am.lock.Unlock()
	return am.agents[playerId]
}

func (am *AgentManage) SetAgent(remoteAddr string, playerId uint64, agent sess.FalconSession) {
	am.lock.Lock()
	defer am.lock.Unlock()
	am.conns[remoteAddr] = playerId
	am.agents[playerId] = agent
}
