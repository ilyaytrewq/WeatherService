package postgres

import (
	"context"
	"time"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
	"github.com/pkg/errors"
)

func (r *PostgresRepo) upsert(ctx context.Context, user *domain.User) (*domain.User, error) {
	now := time.Now().UTC()

	q := r.psql.
		Insert("users").
		Columns("tg_user_id", "tg_chat_id", "tg_username", "email", "password_hash", "created_at", "updated_at").
		Values(user.TgUserId, user.ChatId, user.UserName, user.Email, user.PasswordHash, now, now).
		Suffix(r.getSuffix(user))

	sqlStr, args, err := q.ToSql()
	if err != nil {
		return nil, errors.Wrap(err, "failed to generate sql string")
	}

	var outUser domain.User
	err = r.q(ctx).QueryRow(ctx, sqlStr, args...).Scan(
		&outUser.TgUserId,
		&outUser.ChatId,
		&outUser.UserName,
		&outUser.Email,
		&outUser.PasswordHash,
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to execute query")
	}
	return &outUser, nil
}

func (r *PostgresRepo) getSuffix(user *domain.User) string {
	if user.Email != nil {
		return r.getSuffixUpsertByEmail()
	} else {
		return r.getSuffixUpsertByTgId()
	}
}

func (r *PostgresRepo) getSuffixUpsertByTgId() string {
	suffix := `
		ON CONFLICT (tg_user_id) DO UPDATE
		SET
		  tg_chat_id    = EXCLUDED.chat_id,
		  tg_username   = EXCLUDED.username,
		  email      = EXCLUDED.email,
		  password_hash = EXCLUDED.password_hash,
		  updated_at = EXCLUDED.updated_at
		RETURNING tg_user_id,tg_chat_id, tg_username, email, password_hash, created_at, updated_at`
	return suffix
}

func (r *PostgresRepo) getSuffixUpsertByEmail() string {
	suffix := `
		ON CONFLICT (email) DO UPDATE
		SET
		  tg_user_id    = EXCLUDED.tg_user_id,
		  tg_chat_id    = EXCLUDED.chat_id,
		  tg_username   = EXCLUDED.username,
		  password_hash = EXCLUDED.password_hash,
		  updated_at = EXCLUDED.updated_at
		RETURNING tg_user_id,tg_chat_id, tg_username, email, password_hash, created_at, updated_at`
	return suffix
}
