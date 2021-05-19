package game

import (
	"errors"
	"falcon-net/agent"
	"falcon-net/msg"
	"fmt"
	"github.com/byebyebruce/lockstepserver/network"
	"github.com/byebyebruce/lockstepserver/pb"
	"github.com/byebyebruce/lockstepserver/protocol"
	"honnef.co/go/tools/config"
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
	PlayerAgent *agent.PlayerAgent
	C           *config.Config
}

// Game 一局游戏
type Game struct {
	id         uint64
	startTime  int64
	randomSeed int32
	state      GameState
	seats      map[int]uint64
	players    map[uint64]*Player
	logic      *lockstep
	frameCount uint32
	listener   gameListener
	lock       sync.Mutex //游戏同步锁
}

// NewGame 构造游戏
func NewGame(id uint64, playerAgent *agent.PlayerAgent, randomSeed int32, listener gameListener) *Game {
	g := &Game{
		id:         id,
		seats:      make(map[int]uint64),
		players:    make(map[uint64]*Player),
		logic:      &lockstep{frameCount: 0, frames: make(map[uint32]*frameData)},
		startTime:  time.Now().Unix(),
		randomSeed: randomSeed,
		listener:   listener,
	}
	return g
}

func (g *Game) PlayerJoin(playerAgent *agent.PlayerAgent) (int, error) {
	g.lock.Lock()
	defer g.lock.Unlock()
	if len(g.seats) >= MaxPlayer {
		return -1, fmt.Errorf("game players is full. current player count:%d", len(g.seats))
	}
	for i := 0; i < MaxPlayer; i++ {
		_, exist := g.seats[i]
		if !exist {
			g.seats[i] = playerAgent.PlayerId
			g.players[playerAgent.PlayerId] = &Player{Id: playerAgent.PlayerId, Idx: i, IsReady: false, IsOnline: true,
				LoadingProgress: 0, LastHeartbeatTime: time.Now().Unix(), SendFrameCount: 0, PlayerAgent: playerAgent}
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
func (g *Game) LeaveGame(id uint64) bool {
	g.lock.Lock()
	defer g.lock.Unlock()
	p, ok := g.players[id]
	if !ok {
		return false
	}
	delete(g.players, id)
	delete(g.seats, p.Idx)
	return true
}

// ProcessMsg 处理消息
func (g *Game) ProcessMsg(msg *GameMsg) {
}

// Tick 主逻辑
func (g *Game) Tick(now int64) bool {
	return false
}

// Result 战斗结果
func (g *Game) Result() map[uint64]uint64 {
	return nil
}

// Close 关闭游戏
func (g *Game) Close() {
	msg := protocol.NewPacket(uint8(pb.ID_MSG_Close), nil)
	g.broadcast(msg)
}

// Cleanup 清理游戏
func (g *Game) Cleanup() {

}

func (g *Game) doReady(p *Player) {

}

func (g *Game) checkReady() bool {
	return false
}

func (g *Game) doStart() {

}

func (g *Game) doGameOver() {

}

func (g *Game) pushInput(p *Player, msg *pb.C2S_InputMsg) bool {
	return false
}

func (g *Game) doReconnect(p *Player) {

}

func (g *Game) broadcastFrameData() {

}

func (g *Game) broadcast(msg network.Packet) {
}

func (g *Game) broadcastExclude(msg network.Packet, id uint64) {
}

func (g *Game) getPlayer(id uint64) *Player {
	return g.players[id]
}

func (g *Game) getPlayerCount() int {

	return len(g.players)
}

func (g *Game) getOnlinePlayerCount() int {
	return 0
}

func (g *Game) checkOver() bool {
	return false
}

func (g *Game) isTimeout() bool {
	return g.logic.getFrameCount() > MaxGameFrame
	return true
}
