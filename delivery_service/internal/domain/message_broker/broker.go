package message_broker

import (
	"github.com/ilyaytrewq/delivery_service/internal/domain/message"
)

type MessageBroker interface {
	GetMessage() message.Message
}
