package sender

import (
	"context"

	"github.com/ilyaytrewq/delivery_service/internal/domain/message"
)

type Sender interface {
	Send(ctx context.Context, message *message.Message) error
}
