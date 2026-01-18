package domain

import (
	"github.com/pkg/errors"
)

var (
	ErrEmptyUserName = errors.New("empty user name")
	ErrEmptyDomain   = errors.New("empty domain name")
)

type Email struct {
	Email string `json:"email"`
}

type PasswordHash string
type TgUserId int64
type TgChatId int64
type TgUserName string

type CitiesList []string

func NewEmail(email string) (*Email, error) {
	if err := checkDomain(email); err != nil {
		return nil, errors.Wrap(err, "incorrect domain")
	}
	if err := checkUserName(email); err != nil {
		return nil, errors.Wrap(err, "incorrect user name")
	}
	return &Email{
		Email: email,
	}, nil

}

func checkDomain(domain string) error {
	if domain == "" {
		return ErrEmptyDomain
	}
	return nil
}

func checkUserName(userName string) error {
	if userName == "" {
		return ErrEmptyUserName
	}
	return nil
}
