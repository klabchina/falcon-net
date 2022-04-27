package handler

import (
	"falcon-net/model"
	proto2 "falcon-net/proto"
	"falcon-net/sess"
	"math/rand"

	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
)

func createRoomHandler(_ uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	createRoomMsg := msg.(*proto2.CreateRoomMsg_C2S)
	r, err := model.RoomMan.CreateRoom(createRoomMsg.Name, createRoomMsg.MapType, createRoomMsg.MapSetting, createRoomMsg.RoomType, agent, rand.Int31())
	if err != nil {
		return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C),
			&proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL}, req.Conn)
	}
	return agent.WriteMsgByReqConn(uint8(proto2.ProtoSeq_CreateRoom_S2C),
		&proto2.CreateRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok, Room: model.CreateRoomDTO(r)}, req.Conn)
}

func joinRoomHandler(msgId uint8, msg proto.Message, _ *sess.Req, agent sess.ISession) error {
	joinRoomMsg := msg.(*proto2.JoinRoomMsg_C2S)
	return model.RoomMan.RouteRoomMsg(joinRoomMsg.Name, 0, msgId, msg, agent)
}

func changeRoomInfoHandler(msgId uint8, msg proto.Message, _ *sess.Req, agent sess.ISession) error {
	changeRoomInfoMsg := msg.(*proto2.ChangeRoomInfoMsg_C2S)
	return model.RoomMan.RouteRoomMsg("", changeRoomInfoMsg.RoomId, msgId, msg, agent)
}

func getRoomListHandler(msgId uint8, msg proto.Message, _ *sess.Req, agent sess.ISession) error {
	info := msg.(*proto2.GetRoomListMsg_C2S)
	model.RoomMan.GetRoomList(info.MapType, agent)
	return nil
}

func leaveRoomHandler(msgId uint8, msg proto.Message, _ *sess.Req, agent sess.ISession) error {
	leaveRoomMsg := msg.(*proto2.LeaveRoomC2S)
	return model.RoomMan.RouteRoomMsg("", leaveRoomMsg.RoomId, msgId, leaveRoomMsg, agent)
}

func inputCMDHandler(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	inputMsg := msg.(*proto2.InputCmdMsg_C2S)
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, inputMsg, agent)
}

func process(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	c2sMsg := msg.(*proto2.ProgressMsg_C2S)
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, c2sMsg, agent)
}

func ready(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, msg, agent)
}

func syncFrames(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	if msg == nil {
		return errors.New("sync frame c2s must be not nil")
	}
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, msg, agent)
}

func doResult(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	if msg == nil {
		return errors.New("result c2s must be not nil")
	}
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, msg, agent)
}

func saveSnapShot(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	if msg == nil {
		return errors.New("result c2s must be not nil")
	}
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, msg, agent)
}

func syncPlayerAttr(msgId uint8, msg proto.Message, req *sess.Req, agent sess.ISession) error {
	if msg == nil {
		return errors.New("result c2s must be not nil")
	}
	roomId := agent.GetAttribute(sess.AttrRoomId).(uint64)
	return model.RoomMan.RouteRoomMsg("", roomId, msgId, msg, agent)
}
