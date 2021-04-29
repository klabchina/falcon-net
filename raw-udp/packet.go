package raw_udp

type segment struct {
	size  uint16
	msgId uint8
	data  []byte
}
