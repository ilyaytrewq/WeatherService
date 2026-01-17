package mail

import (
	"context"

	"github.com/ilyaytrewq/delivery_service/internal/config"
	"github.com/ilyaytrewq/delivery_service/internal/domain/message"
	"github.com/ilyaytrewq/delivery_service/internal/pkg/message_builder"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"github.com/wneessen/go-mail"
)

const template = ``

type templateStruct struct {
}
type MailSender struct {
	login    string
	password string
	port     int
	host     string
	client   *mail.Client
}

func NewMailSender(config config.MailConfig) (*MailSender, error) {
	mailSender := &MailSender{
		login:    config.Login,
		password: config.Password,
		port:     config.Port,
		host:     config.Host,
	}

	client, err := mail.NewClient(mailSender.host,
		mail.WithSMTPAuth(mail.SMTPAuthAutoDiscover),
		mail.WithTLSPortPolicy(mail.TLSMandatory),
		mail.WithPort(mailSender.port),
		mail.WithUsername(mailSender.login),
		mail.WithPassword(mailSender.password))
	if err != nil {
		return nil, errors.Wrap(err, "failed create mail client")
	}

	mailSender.client = client
	return mailSender, nil
}

func (ms *MailSender) Send(ctx context.Context, msg message.Message) error {
	mailMsg := message_builder.NewMailMessage(mail.NewMsg())
	if err := mailMsg.SetHeaders(msg.Headers()); err != nil {
		return errors.Wrap(err, "failed set headers")
	}
	if err := mailMsg.BuildBody(template, msg, &templateStruct{}); err != nil {
		return errors.Wrap(err, "failed build body")
	}

	if err := ms.client.DialAndSendWithContext(ctx, mailMsg.Msg); err != nil {
		log.Err(err).Msg("failed to deliver mail")
		return err
	}

	return nil
}
