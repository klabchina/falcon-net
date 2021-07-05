package sess

import (
	"github.com/golang/protobuf/proto"
	"net"
)

type NetChannel int

const (
	TCPChannel NetChannel = iota
	KCPChannel
	UDPChannel
	UNKNOWN
)

type Req struct {
	Payload     []byte
	Conn        net.Conn
	C           *Config
	FromChannel NetChannel
}

type ISession interface {
	ID() string                                 //ID
	Run()                                       //当前session业务处理主循环
	SetAttribute(key string, value interface{}) //设置属性
	GetAttribute(key string) interface{}        //获取属性
	WriteMsg(msgId uint8, content proto.Message, channel NetChannel) error
	WriteMsgByReqConn(msgId uint8, content proto.Message, conn net.Conn) error
	SetConn(channel NetChannel, conn net.Conn) error
	GetConn(channel NetChannel) net.Conn
	Close() error
	OnReq(req *Req) error
	PlayerID() uint64
}
