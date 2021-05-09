package main

import (
	"encoding/binary"
	"falcon-net/msg"
	rawudp "falcon-net/raw-udp"
	"falcon-net/utils"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/smallnest/quick"
	"github.com/urfave/cli/v2"
	"github.com/xtaci/kcp-go"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"time"
)

const (
	readBuffer = 1500
)

type Config struct {
	Listen       string        `json:"listen"`
	RawUdpListen string        `json:"raw-udp-listen"`
	ReadDeadline time.Duration `json:"read-deadline"`
	SockBuf      int           `json:"sockbuf"`
	KcpSockBuf   int           `json:"kcp-sockbuf"`
	TxQueueLen   int           `json:"txqueuelen"`
	Dscp         int           `json:"dscp"`
	SndWnd       int           `json:"sndwnd"`
	RcvWnd       int           `json:"recwnd"`
	KcpMtu       int           `json:"kcp-mtu"`
	NoDelay      int           `json:"nodelay"`
	Interval     int           `json:"interval"`
	Resend       int           `json:"resend"`
	Nc           int           `json:"nc"`
	RpmLimit     int           `json:"rpm-limit"`
	AckNoDelay   bool          `json:"ack-nodelay"`
	Fec          bool          `json:"fec"`
	DataShard    int           `json:"datashard"`
	ParityShard  int           `json:"parityshard"`
}

func main() {
	rand.Seed(int64(time.Now().Nanosecond()))
	log.SetLevel(log.DebugLevel)
	// to catch all uncaught panic
	defer utils.PrintPanicStack()
	// open profiling
	go func() {
		err := http.ListenAndServe("0.0.0.0:6060", nil)
		if err != nil {
			log.Warningf("open golang profiling failed, reason:%v", errors.WithStack(err))
		}
	}()
	app := cli.App{
		Name:    "falcon-net",
		Usage:   "a gateway for games with multi communication channel",
		Version: "0.0.1",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "listen",
				Value: ":6789",
				Usage: "listening address:port",
			},
			&cli.StringFlag{
				Name:  "raw-udp-listen",
				Value: ":6790",
				Usage: "raw udp listening address:port",
			},
			&cli.DurationFlag{
				Name:  "read-deadline",
				Value: 15 * time.Second,
				Usage: "per connection read timeout",
			},
			&cli.IntFlag{
				Name:  "txqueuelen",
				Value: 128,
				Usage: "per connection output message queue, packet will be dropped if exceeds",
			},
			&cli.IntFlag{
				Name:  "sockbuf",
				Value: 0,
				Usage: "per connection tcp socket buffer, 0 means adjust by OS",
			},
			&cli.IntFlag{
				Name:  "kcp-sockbuf",
				Value: 4194304,
				Usage: "UDP listener socket buffer",
			},
			&cli.IntFlag{
				Name:  "sndwnd",
				Value: 32,
				Usage: "per connection KCP send window, package count.",
			},
			&cli.IntFlag{
				Name:  "recwnd",
				Value: 32,
				Usage: "per connection KCP recv window, package count.",
			},
			&cli.IntFlag{
				Name:  "kcp-mtu",
				Value: 1280,
				Usage: "MTU of UDP packets, without IP(20) + UDP(8)",
			},
			&cli.IntFlag{
				Name:  "dscp",
				Value: 46,
				Usage: "set DSCP(6bit)",
			},
			//no delay min rto
			//RTO翻倍vs不翻倍：
			//TCP超时计算是RTOx2，这样连续丢三次包就变成RTOx8了，十分恐怖，而KCP启动快速模式后不x2，只是x1.5（实验证明1.5这个值相对比较好），提高了传输速度。
			&cli.IntFlag{
				Name:  "nodelay",
				Value: 1,
				Usage: "ikcp_nodelay() no delay send ACK. 0 means disable, 1 means enable",
			},
			&cli.IntFlag{
				Name:  "interval",
				Value: 20,
				Usage: "ikcp_nodelay() kcp work frequency, update interval, unit is ms.",
			},
			//快速重传：
			//发送端发送了1,2,3,4,5几个包，然后收到远端的ACK: 1, 3, 4, 5，当收到ACK3时，KCP知道2被跳过1次，收到ACK4时，知道2被跳过了2次，
			//此时可以认为2号丢失，不用等超时，直接重传2号包，大大改善了丢包时的传输速度。
			&cli.IntFlag{
				Name:  "resend",
				Value: 1,
				Usage: "ikcp_nodelay() quick resend mode. 0 means close, 1 means cross one ack will resend",
			},
			//非退让流控：
			//KCP正常模式同TCP一样使用公平退让法则，即发送窗口大小由：发送缓存大小、接收端剩余接收缓存大小、丢包退让及慢启动这四要素决定。
			//但传送及时性要求很高的小数据时，可选择通过配置跳过后两步，仅用前两项来控制发送频率。以牺牲部分公平性及带宽利用率之代价
			&cli.IntFlag{
				Name:  "nc",
				Value: 1,
				Usage: "ikcp_nodelay() non congestion controlled",
			},
			&cli.IntFlag{
				Name:  "rpm-limit",
				Value: 200,
				Usage: "per connection rpm limit",
			},
			//延迟ACK vs 非延迟ACK：
			//TCP为了充分利用带宽，延迟发送ACK（NODELAY都没用），这样超时计算会算出较大 RTT时间，延长了丢包时的判断过程。KCP的ACK是否延迟发送可以调节。
			&cli.BoolFlag{
				Name:  "ack-nodelay",
				Value: true,
				Usage: "flush ack immediately when a packet is received",
			},
			//FEC
			&cli.BoolFlag{
				Name:  "fec",
				Value: false,
				Usage: "if open fec",
			},
			&cli.IntFlag{
				Name:  "datashard,ds",
				Value: 10,
				Usage: "set reed-solomon erasure coding - datashard",
			},
			&cli.IntFlag{
				Name:  "parityshard,ps",
				Value: 3,
				Usage: "set reed-solomon erasure coding - parityshard",
			},
			&cli.StringFlag{
				Name:  "c",
				Value: "", // when the value is not empty, the config path must exists
				Usage: "config from json file, which will override the command from shell",
			},
		},
		Action: func(c *cli.Context) error {
			log.Println("listen:", c.String("listen"))
			log.Println("raw-udp-listen:", c.String("raw-udp-listen"))
			log.Println("read-deadline:", c.Duration("read-deadline"))
			log.Println("sockbuf:", c.Int("sockbuf"))
			log.Println("kcp-sockbuf:", c.Int("kcp-sockbuf"))
			log.Println("txqueuelen:", c.Int("txqueuelen"))
			log.Println("dscp:", c.Int("dscp"))
			log.Println("kcp-sndwnd:", c.Int("sndwnd"))
			log.Println("kcp-rcvwnd:", c.Int("recwnd"))
			log.Println("kcp-mtu:", c.Int("kcp-mtu"))
			log.Println("rpm-limit:", c.Int("rpm-limit"))
			log.Println("ack-nodelay:", c.Bool("ack-nodelay"))
			log.Println("kcp nodelay parameters:", c.Int("nodelay"), c.Int("interval"), c.Int("resend"), c.Int("nc"))
			log.Println("fec", c.Bool("fec"))
			log.Println("datashard", c.Int("datashard"))
			log.Println("parityshard", c.Int("parityshard"))
			if c.String("c") != "" {
				//TODO only load config from json

			}
			//setup net param
			config := &Config{
				Listen:       c.String("listen"),
				RawUdpListen: c.String("raw-udp-listen"),
				ReadDeadline: c.Duration("read-deadline"),
				SockBuf:      c.Int("sockbuf"),
				KcpSockBuf:   c.Int("kcp-sockbuf"),
				TxQueueLen:   c.Int("txqueuelen"),
				Dscp:         c.Int("dscp"),
				SndWnd:       c.Int("sndwnd"),
				RcvWnd:       c.Int("recwnd"),
				KcpMtu:       c.Int("kcp-mtu"),
				NoDelay:      c.Int("nodelay"),
				Interval:     c.Int("interval"),
				Resend:       c.Int("resend"),
				Nc:           c.Int("nc"),
				RpmLimit:     c.Int("rpm-limit"),
				AckNoDelay:   c.Bool("ack-nodelay"),
				Fec:          c.Bool("fec"),
				DataShard:    c.Int("datashard"),
				ParityShard:  c.Int("parityshard"),
			}
			initAgentMan()
			msg.InitMessageCoder()
			go sigHandler()
			go tcpServer(config)
			go kcpServer(config)
			go rawUdpServer(config)
			//go quicServer(config)
			// wait forever
			select {}
		},
	}
	err := app.Run(os.Args)
	if err != nil {
		log.Fatal(err)
		return
	}
}

func tcpServer(c *Config) {
	// resolve address & start listening
	tcpAddr, err := net.ResolveTCPAddr("tcp4", c.Listen)
	checkError(err)
	listener, err := net.ListenTCP("tcp", tcpAddr)
	checkError(err)
	log.Info("TCP listening on:", listener.Addr())
	for {
		conn, err := listener.AcceptTCP()
		if err != nil {
			log.Warning("accept failed:", err)
			continue
		}
		if c.SockBuf > 0 {
			// set socket read buffer
			conn.SetReadBuffer(c.SockBuf)
			// set socket write buffer
			conn.SetWriteBuffer(c.SockBuf)
		}
		go handleClient(conn, c)
	}
}

func kcpServer(c *Config) {
	var lis *kcp.Listener
	if c.Fec {
		l, err := kcp.ListenWithOptions(c.Listen, nil, c.DataShard, c.ParityShard)
		checkError(err)
		lis = l
	} else {
		l, err := kcp.Listen(c.Listen)
		checkError(err)
		lis = l.(*kcp.Listener)
	}
	log.Info("KCP listening on:", lis.Addr())
	if err := lis.SetDSCP(c.Dscp); err != nil {
		log.Println("SetDSCP:", err)
	}
	if err := lis.SetReadBuffer(c.KcpSockBuf); err != nil {
		log.Println("SetReadBuffer:", err)
	}
	if err := lis.SetWriteBuffer(c.KcpSockBuf); err != nil {
		log.Println("SetWriteBuffer:", err)
	}
	// loop accepting
	for {
		conn, err := lis.AcceptKCP()
		if err != nil {
			log.Warning("accept failed:", err)
			continue
		}
		// set kcp parameters
		conn.SetWindowSize(c.SndWnd, c.RcvWnd)
		conn.SetNoDelay(c.NoDelay, c.Interval, c.Resend, c.Nc)
		conn.SetStreamMode(true)
		conn.SetMtu(c.KcpMtu)
		conn.SetACKNoDelay(c.AckNoDelay)
		go handleClient(conn, c)
	}
}

func rawUdpServer(c *Config) {
	l, err := rawudp.ListenWithOptions(c.RawUdpListen)
	if err != nil {
		checkError(err)
	}
	log.Info("RAW-UDP listening on:", l.Addr())
	for {
		conn, err := l.AcceptRawUDP()
		if err != nil {
			log.Warning("accept failed:", err)
			continue
		}
		go handleClient(conn, c)
	}
}

func quicServer(c *Config) {
	l, err := quick.Listen("udp", c.Listen, nil, nil)
	checkError(err)
	log.Info("QUIC listening on:", l.Addr())
	for {
		conn, err := l.Accept()
		if err != nil {
			log.Warning("accept failed:", err)
			continue
		}
		go handleClient(conn, c)
	}
}

func checkError(err error) {
	if err != nil {
		log.Fatal(err)
		os.Exit(-1)
	}
}

type req struct {
	payload []byte
	conn    net.Conn
	c       *Config
}

// PIPELINE #1: handleClient
// the goroutine is used for reading incoming PACKETS
// each packet is defined as :
// | 2B size | 1B msgID |     DATA       |
func handleClient(conn net.Conn, c *Config) {
	defer utils.PrintPanicStack()
	defer func(conn net.Conn) {
		err := conn.Close()
		if err != nil {
			log.Warningf("close conn failed, reason:%v", errors.WithStack(err))
		}
	}(conn)
	die := make(chan struct{})
	// anonymous agent
	anonymousAgent := &playerAgent{}
	anonymousAgent.die = die
	anonymousAgent.in = make(chan *req)
	anonymousAgent.anonymous = true
	// run agent logic
	go anonymousAgent.run()
	_, isRawUDP := conn.(*rawudp.RawUDPSession)
	if isRawUDP {
		// is raw udp session
		for {
			// raw udp，不做任何可靠性处理，由上层应用处理消息丢失
			packet := make([]byte, readBuffer)
			n, err := conn.Read(packet)
			if err != nil {
				log.Warningf("read udp packet failed, ip:%v reason:%v size:%v", conn.RemoteAddr(), err, n)
				return
			}
			payload := packet[2:n]
			agent := agentMan.getAgentByRemote(conn.RemoteAddr().String())
			if agent == nil {
				agent = anonymousAgent
			}
			select {
			case agent.in <- &req{payload: payload, conn: conn, c: c}:
			case <-die:
				return
			}
		}
	} else {
		//read from kcp tcp like streaming
		// for reading the 2-Byte header
		header := make([]byte, 2)
		for {
			// read 2B header
			n, err := io.ReadFull(conn, header)
			if err != nil {
				log.Warningf("read header failed, ip:%v reason:%v size:%v", conn.RemoteAddr(), err, n)
				return
			}
			size := binary.BigEndian.Uint16(header)
			// alloc a byte slice of the size defined in the header for reading data
			payload := make([]byte, size)
			n, err = io.ReadFull(conn, payload)
			if err != nil {
				log.Warningf("read payload failed, ip:%v reason:%v size:%v", conn.RemoteAddr(), err, n)
				return
			}
			agent := agentMan.getAgentByRemote(conn.RemoteAddr().String())
			if agent == nil {
				agent = anonymousAgent
			}
			select {
			case agent.in <- &req{payload: payload, conn: conn, c: c}:
			case <-die:
				return
			}
		}
	}
}
