package msg

import "github.com/golang/protobuf/proto"

type Message struct {
	MsgId uint8
	PbMsg proto.Message
}

func Encode(msg proto.Message) []byte {
	return nil
}

func Decode(packet []byte) *Message {
	return nil
}
