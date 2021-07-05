package model

import (
	"falcon-net/sess"
	"github.com/golang/protobuf/proto"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"net"
	"sync"
)

type FakeSession struct {
	id         string
	lock       sync.RWMutex
	attributes map[string]interface{}
}

type FalconSession struct {
	id         string
	lock       sync.RWMutex
	attributes map[string]interface{}
	die        chan struct{}
	dieOnce    sync.Once
	inQ        chan *sess.Req
	connMap    map[sess.NetChannel]net.Conn
}

func (s *FakeSession) PlayerID() uint64 {
	s.lock.RLock()
	defer s.lock.RUnlock()
	if value, ok := s.attributes["playerID"]; ok {
		return value.(uint64)
	}
	return 0
}

func (s *FakeSession) Close() error {
	return errors.New("not implementation")
}

func (s *FakeSession) Run() {

}
func (s *FakeSession) handleReq(req *sess.Req) error {
	return errors.New("not implementation")
}

func (s *FakeSession) WriteMsg(msgId uint8, content proto.Message, channel sess.NetChannel) error {
	return errors.New("not implementation")
}

func (s *FakeSession) WriteMsgByReqConn(msgId uint8, content proto.Message, conn net.Conn) error {
	return errors.New("not implementation")
}

func (s *FakeSession) SetAttribute(key string, value interface{}) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.attributes[key] = value
}

func (s *FakeSession) GetAttribute(key string) interface{} {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.attributes[key]
}

func (s *FakeSession) SetConn(channel sess.NetChannel, conn net.Conn) error {
	return errors.New("not implementation")
}

func (s *FakeSession) GetConn(channel sess.NetChannel) net.Conn {
	return nil
}

func (s *FakeSession) OnReq(req *sess.Req) error {
	return errors.New("not implementation")
}

func (s *FakeSession) ID() string {
	return s.id
}

func NewFakeSession() sess.ISession {
	session := &FakeSession{
		id:         uuid.New().String(),
		attributes: make(map[string]interface{}),
	}
	return session
}
