package model

import (
	"errors"
	"falcon-net/agent"
	"falcon-net/msg"
	proto2 "falcon-net/proto"
	"fmt"
	"github.com/golang/protobuf/proto"
	log "github.com/sirupsen/logrus"
	"sync"
	"time"
)

// GameState 游戏状态
type GameState int

const (
	Ready  GameState = iota //准备阶段
	Gaming                  //战斗中阶段
	Over                    //结束阶段
	Stop                    //停止
)

const (
	MaxReadyTime         int64  = 20            //准备阶段最长时间，如果超过这个时间没人连进来直接关闭游戏
	MaxGameFrame         uint32 = 30*60*3 + 100 //每局最大帧数
	kMaxFrameDataPerMsg         = 3             //每个消息包最多包含多少个帧数据
	kBadNetworkThreshold        = 2             //这个时间段没有收到心跳包认为他网络很差，不再持续给发包(网络层的读写时间设置的比较长，客户端要求的方案)
	MaxPlayer                   = 6             //游戏最多人数
)

type gameListener interface {
	OnJoinGame(uint64, uint64)
	OnGameStart(uint64)
	OnLeaveGame(uint64, uint64)
	OnGameOver(uint64)
}

type GameMsg struct {
	Msg         *msg.Message
	PlayerAgent agent.Agent
}

// Game 一局游戏
type Game struct {
	lock       sync.Mutex //游戏同步锁
	id         uint64
	startTime  int64
	randomSeed int32
	state      GameState
	seats      map[int]uint64
	players    map[uint64]*Player
	logic      *lockstep
	frameCount uint32
	listener   gameListener
}

// NewGame 构造游戏
func NewGame(id uint64, playerAgent agent.Agent, randomSeed int32, listener gameListener) *Game {
	g := &Game{
		id:         id,
		seats:      make(map[int]uint64),
		players:    make(map[uint64]*Player),
		logic:      &lockstep{frameCount: 0, frames: make(map[uint32]*frameData)},
		startTime:  time.Now().Unix(),
		state:      Ready,
		randomSeed: randomSeed,
		listener:   listener,
	}
	return g
}

func (g *Game) PlayerJoin(playerAgent agent.Agent) (int, error) {
	g.lock.Lock()
	defer g.lock.Unlock()
	if len(g.seats) >= MaxPlayer {
		return -1, fmt.Errorf("game players is full. current player count:%d", len(g.seats))
	}
	for i := 0; i < MaxPlayer; i++ {
		_, exist := g.seats[i]
		if !exist {
			g.seats[i] = playerAgent.PlayerID()
			g.players[playerAgent.PlayerID()] = &Player{Id: playerAgent.PlayerID(), Idx: i, IsReady: false, IsOnline: true,
				LoadingProgress: 0, LastHeartbeatTime: time.Now().Unix(), SendFrameCount: 0, Agent: playerAgent}
			return i, nil
		}
	}
	return -1, errors.New("player join failed")
}

func (g *Game) HashPlayer(playerId uint64) bool {
	g.lock.Lock()
	defer g.lock.Unlock()
	player, ok := g.players[playerId]
	return player != nil && ok
}

// LeaveGame 离开游戏
func (g *Game) LeaveGame(id uint64) (uint64, bool) {
	g.lock.Lock()
	defer g.lock.Unlock()
	p, ok := g.players[id]
	if !ok {
		return 0, false
	}
	delete(g.players, id)
	delete(g.seats, p.Idx)
	return p.Id, true
}

// ProcessMsg 处理消息
func (g *Game) ProcessMsg(msg *GameMsg) {
	switch proto2.ProtoSeq(msg.Msg.MsgId) {
	case proto2.ProtoSeq_JoinRoom_C2S:
		seat, err := g.PlayerJoin(msg.PlayerAgent)
		if err != nil {
			msg.PlayerAgent.WriteMsg(uint8(proto2.ProtoSeq_JoinRoom_S2C), &proto2.JoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_FAIL}, agent.TCPChannel)
		} else {
			msg.PlayerAgent.WriteMsg(uint8(proto2.ProtoSeq_JoinRoom_S2C),
				&proto2.JoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok,
					Room: CreateRoomDTO(g.listener.(*Room))},
				agent.TCPChannel,
			)
			player := g.GetPlayerBySeat(seat)
			playerDTO := &proto2.PlayerDTO{PlayerId: player.Id, Process: player.LoadingProgress,
				SeatIndex: int32(player.Idx), IsReady: player.IsReady}
			g.Broadcast(uint8(proto2.ProtoSeq_OnJoinRoom_S2C),
				&proto2.OnJoinRoomMsg_S2C{ErrorCode: proto2.ErrorCode_ERR_Ok, Player: playerDTO},
				agent.TCPChannel,
				msg.PlayerAgent.PlayerID(),
			)
		}
	case proto2.ProtoSeq_LeaveRoom_C2S:
		playerId, left := g.LeaveGame(msg.PlayerAgent.PlayerID())
		if left {
			g.Broadcast(uint8(proto2.ProtoSeq_LeaveRoom_S2C), &proto2.LeaveRoomS2C{ErrorCode: proto2.ErrorCode_ERR_Ok, PlayerId: playerId}, agent.TCPChannel, 0)
		} else {
			msg.PlayerAgent.WriteMsg(uint8(proto2.ProtoSeq_LeaveRoom_S2C), &proto2.LeaveRoomS2C{ErrorCode: proto2.ErrorCode_ERR_FAIL, PlayerId: 0}, agent.TCPChannel)
		}
	case proto2.ProtoSeq_Ready_C2S:
	case proto2.ProtoSeq_Input_C2S:
	case proto2.ProtoSeq_SyncFrame_C2S:
	}
}

// Tick 主逻辑
func (g *Game) Tick(now int64) bool {
	switch g.state {
	case Ready:
		delta := now - g.startTime
		if delta < MaxReadyTime {
			if g.checkReady() && len(g.players) == MaxPlayer {
				g.doStart()
				g.state = Gaming
			}
		} else {
			if g.getOnlinePlayerCount() > 0 && g.getOnlinePlayerCount() == MaxPlayer {
				g.doStart()
				g.state = Gaming
				log.Warnf("[game(%d)] force start game because ready state is timeout ", g.id)
			} else {
				g.state = Over
				log.Warnf("[game(%d)] game over!! nobody ready", g.id)
			}
		}
		return true
	case Gaming:
		if g.checkOver() {
			g.state = Over
			log.Infof("[game(%d)] game over successfully!!", g.id)
			return true
		}
		if g.isTimeout() {
			g.state = Over
			log.Warnf("[game(%d)] game over successfully!!", g.id)
			return true
		}
		g.logic.tick()
		g.BroadcastFrameData()
		return true
	case Over:
		g.doGameOver()
		g.state = Stop
		log.Infof("[game(%d)] do game over", g.id)
		return true
	case Stop:
		return false
	}
	return false
}

func (g *Game) GetPlayers() map[uint64]*Player {
	return g.players
}

func (g *Game) GetRandSeed() int32 {
	return g.randomSeed
}

// Result 战斗结果
func (g *Game) Result() map[uint64]uint64 {
	return nil
}

// Close 关闭游戏，发送关闭游戏的消息
func (g *Game) Close() {

}

// Cleanup 清理游戏
func (g *Game) Cleanup() {

}

func (g *Game) doReady(p *Player) {

}

func (g *Game) checkReady() bool {
	for _, p := range g.players {
		if !p.IsReady {
			return false
		}
	}
	return true
}

func (g *Game) doStart() {
	g.Broadcast(
		uint8(proto2.ProtoSeq_Start_S2C),
		&proto2.StartMsg_S2C{TimeStamp: g.startTime},
		agent.KCPChannel,
		0,
	)
}

func (g *Game) doGameOver() {

}

func (g *Game) pushInput(p *Player, msg *proto2.InputCmdMsg_C2S) bool {
	return false
}

func (g *Game) doReconnect(p *Player) {

}

func (g *Game) BroadcastFrameData() {
	g.Broadcast(uint8(proto2.ProtoSeq_Frame_S2C), &proto2.FrameMsg_S2C{}, agent.UDPChannel, 0)
}

func (g *Game) Broadcast(msgId uint8, message proto.Message, channel agent.NetChannel, exclude uint64) {
	g.lock.Lock()
	defer g.lock.Unlock()
	//遍历所有用户
	for _, v := range g.players {
		if v.IsOnline && v.Agent != nil {
			if exclude == 0 || exclude != v.Agent.PlayerID() {
				v.Agent.WriteMsg(msgId, message, channel)
			}
		}
	}
}

func (g *Game) getPlayerCount() int {
	g.lock.Lock()
	defer g.lock.Unlock()
	return len(g.players)
}

func (g *Game) getOnlinePlayerCount() int {
	g.lock.Lock()
	defer g.lock.Unlock()
	count := 0
	for _, v := range g.players {
		if v.IsOnline && v.Agent != nil {
			count++
		}
	}
	return count
}

func (g *Game) checkOver() bool {
	return false
}

func (g *Game) isTimeout() bool {
	return g.logic.getFrameCount() > MaxGameFrame
}

func (g *Game) GetPlayerBySeat(seat int) *Player {
	id := g.seats[seat]
	if id != 0 {
		return g.players[id]
	}
	return nil
}

func CreateRoomDTO(r *Room) *proto2.RoomDTO {
	roomDTO := &proto2.RoomDTO{}
	roomDTO.Id = r.RoomID
	roomDTO.Name = r.Name
	roomDTO.RandomSeed = r.Game.GetRandSeed()
	roomDTO.MaxPlayer = MaxPlayer
	for _, player := range r.Game.GetPlayers() {
		playerDTO := &proto2.PlayerDTO{PlayerId: player.Id, Process: player.LoadingProgress, SeatIndex: int32(player.Idx), IsReady: player.IsReady}
		roomDTO.Players = append(roomDTO.Players, playerDTO)
	}
	return roomDTO
}
