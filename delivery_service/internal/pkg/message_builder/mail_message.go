package message_builder

import (
	"bytes"
	"encoding/json"

	"github.com/ilyaytrewq/delivery_service/internal/domain/message"

	"github.com/pkg/errors"
	"github.com/wneessen/go-mail"

	"html/template"
)

var (
	ErrToNotFound      = errors.New("Header \"To\" Not Found")
	ErrFromNotFound    = errors.New("Header \"From\" Not Found")
	ErrToIsNotString   = errors.New("Header \"To\" Not String")
	ErrFromIsNotString = errors.New("Header \"From\" Not String")
)

type MailMessage struct {
	*mail.Msg
}

func NewMailMessage(msg *mail.Msg) *MailMessage {
	return &MailMessage{msg}
}

func (mailMsg *MailMessage) BuildBody(templateStr string, msg message.Message, templateObj any) error {
	mailMsg.SetCharset(mail.CharsetUTF8)
	htmlTemplate, err := template.New("HTMLTemplate").Parse(templateStr)
	if err != nil {
		return errors.Wrap(err, "failed to parse html template")
	}

	if err := json.NewDecoder(bytes.NewReader(msg.Body())).Decode(templateObj); err != nil {
		return errors.Wrap(err, "failed decode body to templateObject")
	}

	err = mailMsg.SetBodyHTMLTemplate(htmlTemplate, templateObj)
	if err != nil {
		return errors.Wrap(err, "failed to set body html template")
	}

	return nil
}

func (mailMsg *MailMessage) SetHeaders(headers map[string]any) error {
	var hasTo bool
	var hasFrom bool
	for k, v := range headers {
		if k == "To" {
			to, ok := v.(string)
			hasTo = true
			if !ok {
				return ErrToIsNotString
			}

			if err := mailMsg.To(to); err != nil {
				return errors.Wrap(err, "failed to set header")
			}
		}
		if k == "From" {
			from, ok := v.(string)
			hasFrom = true
			if !ok {
				return ErrFromIsNotString
			}

			if err := mailMsg.From(from); err != nil {
				return errors.Wrap(err, "failed to set header")
			}
		}
	}
	if !hasTo {
		return ErrToNotFound
	}
	if !hasFrom {
		return ErrFromIsNotString
	}
	
	return nil
}
