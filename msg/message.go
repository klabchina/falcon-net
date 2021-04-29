package msg

type Message struct {
	size  uint16
	msgId uint8
	data  []byte
}

func (m *Message) Encode() []byte {
	return nil
}

func Decode(packet []byte) *Message {
	return nil
}
