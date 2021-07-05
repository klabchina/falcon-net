package handler

import (
	"falcon-net/model"
	"falcon-net/msg"
	proto2 "falcon-net/proto"
	"falcon-net/sess"
	"fmt"
	"github.com/golang/protobuf/proto"
	"github.com/google/uuid"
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

type FalconSession struct {
	id         string
	lock       sync.RWMutex
	attributes map[string]interface{}
	die        chan struct{}
	dieOnce    sync.Once
	inQ        chan *sess.Req
	connMap    map[sess.NetChannel]net.Conn
}

func (s *FalconSession) PlayerID() uint64 {
	s.lock.RLock()
	defer s.lock.RUnlock()
	if value, ok := s.attributes[AttrPlayerId]; ok {
		return value.(uint64)
	}
	return 0
}

func (s *FalconSession) Close() error {
	var once bool
	s.dieOnce.Do(func() {
		//for quit logic main loop
		close(s.die)
		once = true
	})
	if once {
		var result error
		//unregister session
		SessionMan.UnRegister(s)
		s.lock.Lock()
		for channel, conn := range s.connMap {
			if conn != nil {
				if err := conn.Close(); err != nil {
					result = multierror.Append(result, err)
				}
			}
			delete(s.connMap, channel)
		}
		//handle room clean thing
		roomID := s.attributes[sess.AttrRoomId]
		if roomID != nil {
			model.RoomMan.RouteRoomMsg("", roomID.(uint64),
				uint8(proto2.ProtoSeq_InnerSessionClosed_C2S), nil, s)
		}
		s.lock.Unlock()
		return result
	} else {
		return errors.WithStack(io.ErrClosedPipe)
	}
}

func (s *FalconSession) Run() {
	for {
		select {
		case req, ok := <-s.inQ:
			if !ok {
				_ = s.Close()
				return
			}
			err := s.handleReq(req)
			if err != nil {
				_ = s.Close()
				log.Errorf("handle request error:%v", err)
				return
			}
		case <-s.die:
			return
		}
	}
}
func (s *FalconSession) handleReq(req *sess.Req) error {
	message, err := msg.MsgCoder.Decode(req.Payload)
	if err != nil {
		return err
	}
	handler := getHandler(message.MsgId)
	if handler == nil {
		return fmt.Errorf("messagemsg id:%d has not corresponding handler", message.MsgId)
	}
	return handler(message.MsgId, message.PbMsg, req, s)
}

func (s *FalconSession) WriteMsg(msgId uint8, content proto.Message, channel sess.NetChannel) error {
	s.lock.RLock()
	defer s.lock.RUnlock()
	conn, ok := s.connMap[channel]
	if !ok {
		conn = s.connMap[sess.TCPChannel]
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

func (s *FalconSession) WriteMsgByReqConn(msgId uint8, content proto.Message, conn net.Conn) error {
	payload, err := msg.MsgCoder.Encode(msgId, content)
	if err != nil {
		return err
	}
	_, err = conn.Write(payload)
	return err
}

func (s *FalconSession) SetAttribute(key string, value interface{}) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.attributes[key] = value
}

func (s *FalconSession) GetAttribute(key string) interface{} {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.attributes[key]
}

func (s *FalconSession) SetConn(channel sess.NetChannel, conn net.Conn) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	if _, ok := s.connMap[channel]; ok {
		return errors.Errorf("channel [%d] has coressponding connection", channel)
	}
	s.connMap[channel] = conn
	return nil
}

func (s *FalconSession) GetConn(channel sess.NetChannel) net.Conn {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.connMap[channel]
}

func (s *FalconSession) OnReq(req *sess.Req) error {
	select {
	case <-s.die:
		return errors.WithStack(io.ErrClosedPipe)
	case s.inQ <- req:
		return nil
	}
}

func (s *FalconSession) ID() string {
	return s.id
}

func NewSession() sess.ISession {
	session := &FalconSession{
		id:         uuid.New().String(),
		inQ:        make(chan *sess.Req, InQueueSize),
		die:        make(chan struct{}),
		attributes: make(map[string]interface{}),
		connMap:    make(map[sess.NetChannel]net.Conn),
	}
	return session
}

type FalconSessionManage struct {
	sessions    map[uint64]sess.ISession
	addrMapping map[string]uint64
	lock        sync.RWMutex
}

var SessionMan *FalconSessionManage

func InitSessionMan() {
	SessionMan = &FalconSessionManage{
		sessions:    make(map[uint64]sess.ISession),
		addrMapping: make(map[string]uint64),
	}
}

func (sm *FalconSessionManage) GetSessionByRemote(remoteAddr string) sess.ISession {
	sm.lock.RLock()
	defer sm.lock.RUnlock()
	playerId := sm.addrMapping[remoteAddr]
	if playerId == 0 {
		return nil
	} else {
		return sm.sessions[playerId]
	}
}

func (sm *FalconSessionManage) GetSessionByPlayer(playerId uint64) sess.ISession {
	sm.lock.RLock()
	defer sm.lock.RUnlock()
	return sm.sessions[playerId]
}

func (sm *FalconSessionManage) RegisterSession(remoteAddr string, playerId uint64, session sess.ISession) {
	sm.lock.Lock()
	defer sm.lock.Unlock()
	sm.addrMapping[remoteAddr] = playerId
	sm.sessions[playerId] = session
}

func (sm *FalconSessionManage) UnRegister(session sess.ISession) {
	sm.lock.Lock()
	defer sm.lock.Unlock()
	playerId := session.GetAttribute(AttrPlayerId)
	if playerId != nil {
		delete(sm.sessions, playerId.(uint64))
	}
	channels := []sess.NetChannel{sess.TCPChannel, sess.KCPChannel, sess.UDPChannel}
	for _, v := range channels {
		conn := session.GetConn(v)
		if conn != nil {
			delete(sm.addrMapping, conn.RemoteAddr().String())
		}
	}
}
