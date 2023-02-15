package model

import (
	proto2 "falcon-net/proto"
	"falcon-net/sess"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
)

const (
	FrameRate                      = 15                      //房间帧率
	TickTimer                      = time.Second / FrameRate //心跳Timer
	TimeoutTime                    = time.Minute * 10        //房间超时时间
	InQueueSize                    = 256                     //房间队列消息最大值
	MaxReadyTime             int64 = 120                     //准备阶段最长时间，如果超过这个时间没人连进来直接关闭游戏
	MaxPlayer                      = 8                       //游戏最多人数
	kMaxFrameDataPerMsg            = 3                       //每个消息包最多包含多少个帧数据
	kSnapShotLogicDelayFrame       = 320                     //和前端保持一致 快照的逻辑帧间隔
)

// Room 战斗房间
type Room struct {
	wg         sync.WaitGroup
	Name       string
	RoomID     uint64
	MapType    int32
	MapSetting string
	RoomType   int32
	TimeStamp  int64
	SecretKey  string
	die        chan struct{}
	msgQ       chan *GameMsg
	seats      map[int]uint64
	players    map[uint64]*Player
	hostMap    map[uint64]uint64 //托管列表
	lock       sync.Mutex        //房间同步锁
	Game       *Game
}

// NewRoom 构造
func NewRoom(name string, mapType int32, mapSetting string, roomType int32, playerAgent sess.ISession, randomSeed int32) *Room {
	rand.Seed(time.Now().UnixNano())
	r := &Room{
		Name:       name,
		RoomID:     rand.Uint64(),
		MapType:    mapType,
		MapSetting: mapSetting,
		RoomType:   roomType,
		die:        make(chan struct{}),
		msgQ:       make(chan *GameMsg, InQueueSize),
		seats:      make(map[int]uint64),
		players:    make(map[uint64]*Player),
		hostMap:    make(map[uint64]uint64),
		TimeStamp:  time.Now().Unix(),
		SecretKey:  "test_room",
	}
	//构建Game
	r.Game = NewGame(r.RoomID, playerAgent, randomSeed, r)
	return r
}

// HasPlayer 是否有这个player
func (r *Room) HasPlayer(id uint64) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	player, ok := r.players[id]
	return player != nil && ok
}

func (r *Room) CheckHost(id uint64) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	_, ok := r.hostMap[id]
	delete(r.hostMap, id)
	return ok
}

func (r *Room) updatePlayerStatus(act proto2.StatePlayerAction, pos string, extra string, id uint64) (*Player, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	player := r.players[id]
	if player == nil {
		return player, fmt.Errorf("player [%d] is not exist in this game", id)
	}
	switch act {
	case proto2.StatePlayerAction_ACTION_MOVE:
		player.Position = pos
		player.CurrAction = 0
	case proto2.StatePlayerAction_ACTION_MOTION:
		i, err := strconv.Atoi(extra)
		if err == nil {
			player.CurrAction = int32(i)
		}

	}

	return player, nil
}

func (r *Room) NeedFrameTick() bool {
	return r.RoomType == 0
}

func (r *Room) OnMessage(msg *GameMsg) error {
	select {
	case <-r.die:
		return errors.New("room is closed")
	case r.msgQ <- msg:
		return nil
	}
}

// Run 主循环
func (r *Room) Run() {
	r.wg.Add(1)
	defer r.wg.Done()
	defer func() {
		r.cleanup()
		log.Warnf("[room(%d)] quit! total time=[%d]", r.RoomID, time.Now().Unix()-r.TimeStamp)
	}()
	//心跳
	tickerTick := time.NewTicker(TickTimer)
	defer tickerTick.Stop()
	//超时timer
	// timeoutTimer := time.NewTimer(TimeoutTime)
	// defer timeoutTimer.Stop()
	log.Infof("[room(%d)] running...", r.RoomID)
LOOP:
	for {
		select {
		case wrapMsg := <-r.msgQ:
			r.ProcessMsg(wrapMsg)
		case <-tickerTick.C:
			if !r.Game.Tick(time.Now().Unix()) {
				log.Infof("[room(%d)] tick over", r.RoomID)
				//用来标起退出for循环，不标记的话，则退出case
				break LOOP
			}
		case <-r.die:
			log.Errorf("[room(%d)] force exit", r.RoomID)
			return
			// case <-timeoutTimer.C:
			// 	log.Errorf("[room(%d)] time out", r.RoomID)
			// 	return
		}
	}
	r.Game.Close()
	log.Infof("[room(%d)] quiting...", r.RoomID)
	waitMoment := time.NewTimer(time.Second * 3)
	<-waitMoment.C
}

// Stop 强制关闭
func (r *Room) Stop() {
	close(r.die)
	r.wg.Wait()
}

// ProcessMsg 处理消息
func (r *Room) ProcessMsg(msg *GameMsg) {
	switch proto2.ProtoSeq(msg.Msg.MsgId) {
	case proto2.ProtoSeq_JoinRoom_C2S:
		seat, err := r.playerJoin(msg.PlayerSession)
		if err != nil {
			msg.PlayerSession.WriteMsg(
				uint8(proto2.ProtoSeq_JoinRoom_S2C),
				&proto2.JoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL},
				sess.TCPChannel,
			)
		} else {
			joinS2C := &proto2.JoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok, Room: CreateRoomDTO(r)}
			if r.Game.snapShot.hasSnapShot() {
				joinS2C.SnapInfo = r.Game.snapShot.GetSnapDto()
			}
			joinS2C.HasHost = r.CheckHost(msg.PlayerSession.PlayerID())
			msg.PlayerSession.WriteMsg(
				uint8(proto2.ProtoSeq_JoinRoom_S2C),
				joinS2C,
				sess.TCPChannel,
			)
			player := r.getPlayerBySeat(seat)
			playerDTO := &proto2.PlayerDTO{PlayerId: player.Id,
				Process:   player.LoadingProgress,
				SeatIndex: int32(player.Idx), IsReady: player.IsReady,
				Postion:  player.Position,
				Rotation: player.Rotation,
				Action:   player.CurrAction,
			}
			r.broadcast(
				uint8(proto2.ProtoSeq_OnJoinRoom_S2C),
				&proto2.OnJoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok, Player: playerDTO},
				sess.TCPChannel,
				msg.PlayerSession.PlayerID(),
			)
		}
	case proto2.ProtoSeq_LeaveRoom_C2S:
		playerId, left := r.leaveRoom(msg.PlayerSession.PlayerID())
		if left {
			r.broadcast(
				uint8(proto2.ProtoSeq_LeaveRoom_S2C),
				&proto2.LeaveRoomS2C{ErrorCode: proto2.ErrorCode_ERR_Ok, PlayerId: playerId},
				sess.TCPChannel,
				0,
			)
			msg.PlayerSession.WriteMsg(uint8(proto2.ProtoSeq_LeaveRoom_S2C),
				&proto2.LeaveRoomS2C{ErrorCode: proto2.ErrorCode_ERR_Ok, PlayerId: 0},
				sess.TCPChannel,
			)
		} else {
			log.Errorf("leave room failed")
		}
	case proto2.ProtoSeq_ChangeRoomInfo_C2S:
		changeRoomInfoMsg := msg.Msg.PbMsg.(*proto2.ChangeRoomInfoMsg_C2S)
		result := r.updateMapInfo(changeRoomInfoMsg.MapType, changeRoomInfoMsg.MapSetting, msg.PlayerSession.PlayerID())
		if result {
			r.broadcast(
				uint8(proto2.ProtoSeq_ChangeRoomInfo_S2C),
				&proto2.ChangeRoomInfoMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok, MapType: changeRoomInfoMsg.MapType, MapSetting: changeRoomInfoMsg.MapSetting},
				sess.TCPChannel, 0,
			)
		} else {
			msg.PlayerSession.WriteMsg(uint8(proto2.ProtoSeq_ChangeRoomInfo_S2C),
				&proto2.ChangeRoomInfoMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL},
				sess.TCPChannel,
			)
		}
	case proto2.ProtoSeq_GameSnapShot_C2S:
		snapShot := msg.Msg.PbMsg.(*proto2.GameSnapShotMsg_C2S)
		r.Game.snapShot.saveSnapShot(msg.PlayerSession.PlayerID(), snapShot.FrameId, snapShot.SnapInfo)
		r.Game.clearFrame(snapShot.FrameId)
		msg.PlayerSession.WriteMsg(uint8(proto2.ProtoSeq_GameSnapShot_S2C),
			&proto2.GameSnapShotMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok},
			sess.TCPChannel,
		)
		//推送同步给 重连等待的玩家
		if snapShot.TrustUser != 0 {
			r.broadcastOnly(
				uint8(proto2.ProtoSeq_SyncSnapShot_S2C),
				&proto2.SyncSnapShotMsg_S2C{SnapInfo: snapShot.SnapInfo},
				sess.TCPChannel, snapShot.TrustUser,
			)
		}
	case proto2.ProtoSeq_Ready_C2S:
		player, err := r.handleReady(msg.PlayerSession.PlayerID())
		if err != nil {
			log.Error()
			return
		}
		r.broadcast(
			uint8(proto2.ProtoSeq_Ready_S2C),
			&proto2.ReadyMsg_S2C{IsReady: player.IsReady, PlayerId: player.Id},
			sess.TCPChannel, player.Id,
		)
	case proto2.ProtoSeq_Input_C2S:
		err := r.inputCMD(msg.Msg.PbMsg.(*proto2.InputCmdMsg_C2S), msg.PlayerSession.PlayerID())
		if err != nil {
			log.Error(err)
			return
		}
	case proto2.ProtoSeq_SyncFrame_C2S:
		c2sMsg := msg.Msg.PbMsg.(*proto2.SyncFrameMsg_C2S)
		var frames []*proto2.FrameData
		var err error
		if len(c2sMsg.GetFrameIds()) > 0 {
			frames, err = r.Game.getFrameData(c2sMsg.GetFrameIds())
		} else {
			frames, err = r.Game.getFrameDataBySe(c2sMsg.GetFrameStart(), c2sMsg.GetFrameEnd())
		}

		if err != nil {
			log.Error(err)
			return
		}
		msg.PlayerSession.WriteMsg(
			uint8(proto2.ProtoSeq_SyncFrame_S2C),
			&proto2.SyncFrameMsg_S2C{Frames: frames},
			sess.TCPChannel,
		)
	case proto2.ProtoSeq_Result_C2S:
		c2sMsg := msg.Msg.PbMsg.(*proto2.ResultMsg_C2S)
		log.Infof("result:%s", c2sMsg)
		r.handleResult(msg.PlayerSession.PlayerID(), c2sMsg.IsPlayerWin)
	case proto2.ProtoSeq_Progress_C2S:
		c2sMsg := msg.Msg.PbMsg.(*proto2.ProgressMsg_C2S)
		player, err := r.handleProcess(c2sMsg.GetPro(), msg.PlayerSession.PlayerID())
		if err != nil {
			log.Error(err)
			return
		}
		r.broadcast(
			uint8(proto2.ProtoSeq_Progress_S2C),
			&proto2.ProgressMsg_S2C{Pro: player.LoadingProgress, PlayerId: player.Id},
			sess.TCPChannel, player.Id,
		)
	case proto2.ProtoSeq_InnerSessionClosed_C2S:
		r.onSessionClosed(msg.PlayerSession)
	case proto2.ProtoSeq_SyncPlayerAttr_C2S:
		c2sMsg := msg.Msg.PbMsg.(*proto2.SyncPlayerAttrMsg_C2S)
		player, err := r.updatePlayerStatus(c2sMsg.GetAction(), c2sMsg.GetPos(), c2sMsg.GetExtra(), msg.PlayerSession.PlayerID())
		if err != nil {
			log.Error(err)
			return
		}
		r.broadcast(
			uint8(proto2.ProtoSeq_SyncPlayerAttr_S2C),
			&proto2.SyncPlayerAttrMsg_S2C{Action: c2sMsg.Action, Pos: c2sMsg.Pos, Extra: c2sMsg.Extra, PlayerId: player.Id, SeatIndex: int32(player.Idx)},
			sess.TCPChannel, player.Id,
		)
	}
}

//加入房间
func (r *Room) playerJoin(session sess.ISession) (int, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if len(r.seats) >= MaxPlayer {
		return -1, fmt.Errorf("game players is full. current player count:%d", len(r.seats))
	}
	roomPlayer, existPlayer := r.players[session.PlayerID()]
	if existPlayer {
		roomPlayer.IsOnline = true
		roomPlayer.Session = session
		session.SetAttribute(sess.AttrRoomId, r.RoomID)
		return roomPlayer.Idx, nil
	} else {
		for i := 0; i < MaxPlayer; i++ {
			_, exist := r.seats[i]
			if !exist {
				r.seats[i] = session.PlayerID()
				r.players[session.PlayerID()] = &Player{
					Id:                session.PlayerID(),
					Idx:               i,
					IsOnline:          true,
					IsReady:           false,
					LoadingProgress:   0,
					LastHeartbeatTime: time.Now().Unix(),
					SendFrameCount:    0,
					Session:           session,
				}
				session.SetAttribute(sess.AttrRoomId, r.RoomID)
				return i, nil
			}
		}
	}

	return -1, errors.New("player join failed")
}

func (r *Room) updateMapInfo(mapType int32, mapSetting string, playerId uint64) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	isRoomOwner := false
	for _, v := range r.players {
		if v.Idx == 0 && v.Id == playerId {
			isRoomOwner = true
		}
	}

	if isRoomOwner {
		r.MapType = mapType
		r.MapSetting = mapSetting
		return true
	}
	return false
}

//LeaveRoom 离开房间
func (r *Room) leaveRoom(id uint64) (uint64, bool) {
	r.lock.Lock()
	defer r.lock.Unlock()
	p, ok := r.players[id]
	if !ok {
		return 0, false
	}
	delete(r.players, id)
	delete(r.seats, p.Idx)
	if p.Session != nil {
		p.Session.SetAttribute(sess.AttrRoomId, nil)
	}
	return p.Id, true
}

func (r *Room) getPlayerBySeat(seat int) *Player {
	r.lock.Lock()
	defer r.lock.Unlock()
	id := r.seats[seat]
	if id != 0 {
		return r.players[id]
	}
	return nil
}

func (r *Room) broadcast(msgId uint8, message proto.Message, channel sess.NetChannel, exclude uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()
	//遍历所有用户
	for _, v := range r.players {
		if v.IsOnline && v.Session != nil {
			if exclude == 0 || exclude != v.Session.PlayerID() {
				log.Infof("write msg id:%d,msg content:%v", msgId, message)
				err := v.Session.WriteMsg(msgId, message, channel)
				if err != nil {
					log.Error(err)
				}
			}
		}
	}
}

func (r *Room) broadcastOnly(msgId uint8, message proto.Message, channel sess.NetChannel, include uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()
	//遍历所有用户
	for _, v := range r.players {
		if v.IsOnline && v.Session != nil {
			if include == v.Session.PlayerID() {
				log.Infof("write msg id:%d,msg content:%v", msgId, message)
				err := v.Session.WriteMsg(msgId, message, channel)
				if err != nil {
					log.Error(err)
				}
			}
		}
	}
}

func (r *Room) handleReady(playerId uint64) (*Player, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	player := r.players[playerId]
	if player == nil {
		return nil, fmt.Errorf("player [%d] is not exist in this game", playerId)
	}
	player.IsReady = !player.IsReady
	return player, nil
}

func (r *Room) inputCMD(input *proto2.InputCmdMsg_C2S, playerId uint64) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	player := r.players[playerId]
	if player == nil {
		return fmt.Errorf("player [%d] isn't in this game", playerId)
	}
	if len(input.GetCmdList()) > 0 {
		player.LastInput = append(player.LastInput, &InputCMD{
			playerId:      playerId,
			cmd:           input.GetCmdList(),
			lastTime:      time.Now().Unix(),
			clientFrameId: input.GetClientFrameId(),
		})
	}

	if len(input.GetHostFrames()) > 0 {
		for _, frame := range input.HostFrames {
			hostPlayer := r.players[frame.PlayerId]
			if hostPlayer == nil {
				log.Warnf("player [%d] isn't in this game", hostPlayer)
				continue
			}
			hostPlayer.LastInput = append(hostPlayer.LastInput, &InputCMD{
				playerId: frame.PlayerId,
				cmd:      frame.GetCmdList(),
				lastTime: time.Now().Unix(),
			})
		}
	}
	return nil
}

func (r *Room) handleProcess(process int32, playerId uint64) (*Player, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	player := r.players[playerId]
	if player == nil {
		return nil, fmt.Errorf("player [%d] is not exist in this game", playerId)
	}
	player.LoadingProgress = process
	return player, nil
}

func (r *Room) checkAllReady() bool {
	for _, p := range r.players {
		if !p.IsReady {
			return false
		}
	}
	return true
}

func (r *Room) getOnlinePlayerCount() int {
	r.lock.Lock()
	defer r.lock.Unlock()
	count := 0
	for _, v := range r.players {
		if v.IsOnline && v.Session != nil {
			count++
		}
	}
	return count
}

func (r *Room) canDoFirstFrame() bool {
	for _, p := range r.players {
		if !p.IsReady {
			return false
		}
		log.Debugf("check do first frame player [%d] process [%d]", p.Id, p.LoadingProgress)
		if p.LoadingProgress < 100 {
			return false
		}
	}
	return true
}

func (r *Room) onSessionClosed(session sess.ISession) {
	player := r.players[session.PlayerID()]
	player.IsOnline = false
	player.Session = nil
	if r.Game.state == Ready {
		// 游戏开始后 断线 认为玩家还是在房间 只是待机
		r.leaveRoom(player.Id)
	} else {
		//广播 玩家掉线 并指定委托玩家
		var trustPlayerId uint64 = 0
		var trustPlayerIdx int = 0
		lostUsers := make([]uint64, 0)
		lostUsers = append(lostUsers, player.Id)
		for _, v := range r.players {
			if v.IsOnline && v.Id != player.Id {
				trustPlayerId = v.Id
				trustPlayerIdx = v.Idx
				r.hostMap[player.Id] = trustPlayerId

				// 如果当前掉线玩家 还在托管其他玩家的情况
				for lostUser, hostUser := range r.hostMap {
					if hostUser == player.Id {
						r.hostMap[lostUser] = trustPlayerId
						lostUsers = append(lostUsers, lostUser)
						break
					}
				}

				break
			}
		}

		r.broadcast(uint8(proto2.ProtoSeq_LostNetWork_S2C),
			&proto2.LostNetworkS2C{PlayerId: lostUsers, TrustPlayerId: trustPlayerId, TrustIndex: int32(trustPlayerIdx)},
			sess.TCPChannel,
			player.Id)
	}
}

func (r *Room) handleResult(playerId uint64, isWin bool) {
	player := r.players[playerId]
	player.Result = &Result{playerId, isWin}
}

func CreateRoomDTO(r *Room) *proto2.RoomDTO {
	roomDTO := &proto2.RoomDTO{}
	roomDTO.Id = r.RoomID
	roomDTO.Name = r.Name
	roomDTO.MapType = r.MapType
	roomDTO.MapSetting = r.MapSetting
	roomDTO.RandomSeed = r.Game.GetRandSeed()
	roomDTO.MaxPlayer = MaxPlayer
	roomDTO.Status = int32(r.Game.state)
	roomDTO.RoomType = r.RoomType
	for _, player := range r.players {
		playerDTO := &proto2.PlayerDTO{
			PlayerId:  player.Id,
			Process:   player.LoadingProgress,
			SeatIndex: int32(player.Idx),
			IsReady:   player.IsReady,
			Postion:   player.Position,
			Rotation:  player.Rotation,
			Action:    player.CurrAction,
		}
		roomDTO.Players = append(roomDTO.Players, playerDTO)
	}
	return roomDTO
}

func (r *Room) cleanup() {
	r.players = nil
	r.seats = nil
	r.SecretKey = ""
	r.Name = ""
	r.Game = nil
}
