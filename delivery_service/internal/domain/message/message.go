package message

type Message interface {
	Body() []byte
	Headers() map[string]any
}
