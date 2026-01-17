package domain

import (
	"time"
)

type User struct {
	TelegramUserID int64     `json:"TelegramUserID,required"`
	ChatID         int64     `json:"ChatID,required"`
	Username       string    `json:"Username,required"`
	Email          string    `json:"Email"`
	Cities         Cities    `json:"Cities,required"`
	RegisteredAt   time.Time `json:"RegisteredAt,required"`
}
