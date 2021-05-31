package sess

import "time"

const (
	AttrRoomId = "RoomID"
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
