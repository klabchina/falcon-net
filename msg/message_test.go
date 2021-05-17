package msg

import (
	"encoding/binary"
	proto2 "falcon-net/proto"
	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestDecode(t *testing.T) {
	InitMessageCoder()
	msg := &proto2.ConnectMsg_C2S{BattleId: 100, PlayerId: 200, Token: "token"}
	c, err := proto.Marshal(msg)
	assert.Nil(t, err)
	payload := make([]byte, len(c)+1)
	payload[0] = uint8(proto2.ProtoSeq_Connect_C2S)
	copy(payload[1:], c)
	message, err := MsgCoder.Decode(payload)
	assert.Nil(t, err)
	assert.Equal(t, uint8(proto2.ProtoSeq_Connect_C2S), message.MsgId)
	assert.Equal(t, msg.GetBattleId(), message.PbMsg.(*proto2.ConnectMsg_C2S).GetBattleId())
	assert.Equal(t, msg.GetToken(), message.PbMsg.(*proto2.ConnectMsg_C2S).GetToken())
}

func TestEncode(t *testing.T) {
	InitMessageCoder()
	msg := &proto2.ConnectMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok}
	c, err := proto.Marshal(msg)
	assert.Nil(t, err)
	payload, err := MsgCoder.Encode(uint8(proto2.ProtoSeq_Connect_S2C), msg)
	assert.Nil(t, err)
	assert.NotNil(t, payload)
	assert.Equal(t, len(c)+3, len(payload))
	msgLen := binary.BigEndian.Uint16(payload)
	assert.Equal(t, uint16(len(c)+1), msgLen)
}

func TestEncodeEmptyMsg(t *testing.T) {
	InitMessageCoder()
	payload, err := MsgCoder.Encode(uint8(proto2.ProtoSeq_Heartbeat_S2C), nil)
	assert.Nil(t, err)
	assert.Equal(t, 3, len(payload))
	msgLen := binary.BigEndian.Uint16(payload)
	assert.Equal(t, uint16(1), msgLen)
}
