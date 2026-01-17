package rabbit

type RabbitMessage struct {
	body    []byte
	headers map[string]any
}

func NewRabbitMessage(body []byte, headers map[string]any) *RabbitMessage {
	return &RabbitMessage{
		body:    body,
		headers: headers,
	}
}

func (r *RabbitMessage) Body() []byte {
	return r.body
}

func (r *RabbitMessage) Headers() map[string]any {
	return r.headers
}
