package domain

import (
	"time"

	"github.com/pkg/errors"
	"golang.org/x/crypto/bcrypt"
)

type User struct {
	Email        *Email
	PasswordHash *PasswordHash

	UserName *TgUserName
	ChatId   *TgChatId
	TgUserId *TgUserId

	Cities *CitiesList

	CreatedAt time.Time
	UpdatedAt time.Time
}

func NewUser(email *Email, password string, userName *TgUserName, chatId *TgChatId, tgUserId *TgUserId) (*User, error) {
	user := &User{}

	if email != nil && password != "" {
		user.Email = email

		hash, err := getPasswordHash(email, password)
		if err != nil {
			return nil, err
		}
		passwordHash := PasswordHash(hash)
		user.PasswordHash = &passwordHash
	}

	if tgUserId != nil && chatId != nil {
		user.ChatId = chatId
		user.TgUserId = tgUserId
	}

	user.UserName = userName

	if user.Email == nil && user.TgUserId == nil {
		return nil, errors.New("email or tg_user_id is required")
	}

	user.CreatedAt = time.Now().UTC()
	user.UpdatedAt = time.Now().UTC()

	return user, nil
}

func getPasswordHash(email *Email, password string) (string, error) {
	bytes, err := bcrypt.GenerateFromPassword([]byte(email.Email+password), 14)
	if err != nil {
		return "", errors.Wrap(err, "failed to generate password hash")
	}

	return string(bytes), nil
}
