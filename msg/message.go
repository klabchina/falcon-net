package msg

import (
	"encoding/binary"
	proto2 "falcon-net/proto"
	"fmt"
	"reflect"

	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
)

type Message struct {
	MsgId uint8
	PbMsg proto.Message
}

type MessageCoder interface {
	Encode(msgId uint8, msg proto.Message) ([]byte, error)
	Decode(packet []byte) (*Message, error)
}

type StdMessageCoder struct {
	_decodingMap map[uint8]reflect.Type
	_encodingMap map[reflect.Type]uint8
}

var MsgCoder MessageCoder

func InitMessageCoder() {
	coder := &StdMessageCoder{_decodingMap: make(map[uint8]reflect.Type), _encodingMap: make(map[reflect.Type]uint8)}
	// connect msg
	coder.registerDecoding((uint8)(proto2.ProtoSeq_Connect_C2S), (*proto2.ConnectMsg_C2S)(nil))
	coder.registerEncoding((*proto2.ConnectMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_Connect_S2C))
	// create room
	coder.registerDecoding((uint8)(proto2.ProtoSeq_CreateRoom_C2S), (*proto2.CreateRoomMsg_C2S)(nil))
	coder.registerEncoding((*proto2.CreateRoomMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_CreateRoom_S2C))
	// join room
	coder.registerDecoding((uint8)(proto2.ProtoSeq_JoinRoom_C2S), (*proto2.JoinRoomMsg_C2S)(nil))
	coder.registerEncoding((*proto2.JoinRoomMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_JoinRoom_S2C))
	coder.registerEncoding((*proto2.OnJoinRoomMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_OnJoinRoom_S2C))
	// update room info
	coder.registerDecoding((uint8)(proto2.ProtoSeq_ChangeRoomInfo_C2S), (*proto2.ChangeRoomInfoMsg_C2S)(nil))
	coder.registerEncoding((*proto2.ChangeRoomInfoMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_ChangeRoomInfo_S2C))
	// leave room
	coder.registerDecoding((uint8)(proto2.ProtoSeq_LeaveRoom_C2S), (*proto2.LeaveRoomC2S)(nil))
	coder.registerEncoding((*proto2.LeaveRoomS2C)(nil), (uint8)(proto2.ProtoSeq_LeaveRoom_S2C))

	// get room list
	coder.registerDecoding((uint8)(proto2.ProtoSeq_GetRoomList_C2S), (*proto2.GetRoomListMsg_C2S)(nil))
	coder.registerEncoding((*proto2.GetRoomListMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_GetRoomList_S2C))
	// start game
	coder.registerEncoding((*proto2.StartMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_Start_S2C))
	// input command
	coder.registerDecoding((uint8)(proto2.ProtoSeq_Input_C2S), (*proto2.InputCmdMsg_C2S)(nil))
	// frame lockstep
	coder.registerEncoding((*proto2.FrameMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_Frame_S2C))
	// process
	coder.registerDecoding((uint8)(proto2.ProtoSeq_Progress_C2S), (*proto2.ProgressMsg_C2S)(nil))
	coder.registerEncoding((*proto2.ProgressMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_Progress_S2C))
	// sync frame data
	coder.registerDecoding((uint8)(proto2.ProtoSeq_SyncFrame_C2S), (*proto2.SyncFrameMsg_C2S)(nil))
	coder.registerEncoding((*proto2.SyncFrameMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_SyncFrame_S2C))
	// start game2
	coder.registerEncoding((*proto2.GameStartMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_GameStart_S2C))
	// lost network
	coder.registerEncoding((*proto2.LostNetworkS2C)(nil), (uint8)(proto2.ProtoSeq_LostNetWork_S2C))
	// snapshot push
	coder.registerEncoding((*proto2.SyncSnapShotMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_SyncSnapShot_S2C))
	//ready
	coder.registerEncoding((*proto2.ReadyMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_Ready_S2C))
	// result
	coder.registerDecoding((uint8)(proto2.ProtoSeq_Result_C2S), (*proto2.ResultMsg_C2S)(nil))

	// snapshot
	coder.registerDecoding((uint8)(proto2.ProtoSeq_GameSnapShot_C2S), (*proto2.GameSnapShotMsg_C2S)(nil))
	coder.registerEncoding((*proto2.GameSnapShotMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_GameSnapShot_S2C))

	// sync player attr
	coder.registerDecoding((uint8)(proto2.ProtoSeq_SyncPlayerAttr_C2S), (*proto2.SyncPlayerAttrMsg_C2S)(nil))
	coder.registerEncoding((*proto2.SyncPlayerAttrMsg_S2C)(nil), (uint8)(proto2.ProtoSeq_SyncPlayerAttr_S2C))

	MsgCoder = coder
}

func (c *StdMessageCoder) registerDecoding(msgId uint8, prototypeMsg interface{}) error {
	msgType := reflect.TypeOf(prototypeMsg)
	if msgType == nil || msgType.Kind() != reflect.Ptr {
		return errors.New("registerDecoding protocol message pointer required")
	}
	c._decodingMap[msgId] = msgType
	return nil
}

func (c *StdMessageCoder) registerEncoding(prototypeMsg interface{}, msgId uint8) error {
	msgType := reflect.TypeOf(prototypeMsg)
	if msgType == nil || msgType.Kind() != reflect.Ptr {
		return errors.New("registerEncoding protocol message pointer required")
	}
	c._encodingMap[msgType] = msgId
	return nil
}

func (c *StdMessageCoder) Encode(msgId uint8, msg proto.Message) ([]byte, error) {
	if msg != nil {
		msgType := reflect.TypeOf(msg)
		msgIdTmp, ok := c._encodingMap[msgType]
		if !ok {
			return nil, fmt.Errorf("the msg type has no corresponding msg id, msg type:%v", msgType)
		}
		msgBody, err := proto.Marshal(msg)
		if err != nil {
			return nil, err
		}
		payload := make([]byte, len(msgBody)+3)
		//write length
		binary.BigEndian.PutUint16(payload, uint16(len(msgBody)+1))
		//write msg id
		payload[2] = msgIdTmp
		//write body
		copy(payload[3:], msgBody)
		return payload, nil
	}
	if msgId != 0 {
		payload := make([]byte, 3)
		binary.BigEndian.PutUint16(payload, uint16(1))
		payload[2] = msgId
		return payload, nil
	}
	return nil, errors.New("both msg id and msg are nil")
}

func (c *StdMessageCoder) Decode(packet []byte) (*Message, error) {
	msgId := packet[0]
	msgType, ok := c._decodingMap[msgId]
	if len(packet) == 1 {
		if ok {
			msg := reflect.New(msgType.Elem()).Interface().(proto.Message)
			return &Message{MsgId: msgId, PbMsg: msg}, nil
		} else {
			return &Message{MsgId: packet[0], PbMsg: nil}, nil
		}
	} else {
		if ok {
			msg := reflect.New(msgType.Elem()).Interface().(proto.Message)
			proto.Unmarshal(packet[1:], msg)
			return &Message{MsgId: msgId, PbMsg: msg}, nil
		} else {
			return nil, fmt.Errorf("the req payload contains msg body, but decoding map has no corresponding msg type, msg id:%d", msgId)
		}
	}
}
