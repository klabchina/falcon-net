package msg

import "github.com/golang/protobuf/proto"



type Message struct {
	msgId uint8
	pbMsg proto.Message
}

func (m *Message) Encode() []byte {
	return nil
}

func Decode(packet []byte) *Message {
	return nil
}
