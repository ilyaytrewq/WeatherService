package rabbit

import (
	"github.com/ilyaytrewq/delivery_service/internal/config"
	"github.com/ilyaytrewq/delivery_service/internal/domain/message"
	"github.com/rs/zerolog/log"
	"github.com/wagslane/go-rabbitmq"
)

type RabbitMessageBroker struct {
	messageChanel chan message.Message
}

func NewRabbitMessageBroker(consumer rabbitmq.Consumer, config config.MessageBrokerConfig) *RabbitMessageBroker {
	messageChanel := make(chan message.Message, config.CountOfMessages)
	handler := func(d rabbitmq.Delivery) rabbitmq.Action {
		messageChanel <- NewRabbitMessage(d.Body, d.Headers)
		return rabbitmq.Ack
	}

	go func(consumer rabbitmq.Consumer) {
		err := consumer.Run(handler)
		if err != nil {
			log.Error().Err(err).Msg("failed to start consumer")
		}
	}(consumer)

	return &RabbitMessageBroker{
		messageChanel: make(chan message.Message, config.CountOfMessages),
	}
}

func (r *RabbitMessageBroker) GetMessage() message.Message {
	return <-r.messageChanel
}
