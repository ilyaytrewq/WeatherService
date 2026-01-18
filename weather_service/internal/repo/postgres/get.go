package postgres

import (
	"context"

	sq "github.com/Masterminds/squirrel"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
	"github.com/pkg/errors"
)

func (r *PostgresRepo) getUser(ctx context.Context, eq sq.Eq) (*domain.User, error) {
	q := r.psql.
		Select("tg_user_id", "tg_chat_id", "tg_username", "email", "created_at", "updated_at").
		From("user").
		Where(eq)

	sqlStr, args, err := q.ToSql()
	if err != nil {
		return nil, errors.Wrap(err, "error building sql")
	}

	var user domain.User
	err = r.q(ctx).QueryRow(ctx, sqlStr, args...).Scan(
		&user.TgUserId,
		&user.ChatId,
		&user.UserName,
		&user.Email,
		&user.CreatedAt,
		&user.UpdatedAt,
	)
	if err != nil {
		return nil, errors.Wrap(err, "error getting user")
	}

	return &user, nil
}

func (r *PostgresRepo) getByEmail(ctx context.Context, email *domain.Email) (*domain.User, error) {
	eq := sq.Eq{"email": email}
	return r.getUser(ctx, eq)
}

func (r *PostgresRepo) getByTgId(ctx context.Context, tgId domain.TgUserId) (*domain.User, error) {
	eq := sq.Eq{"tg_user_id": tgId}
	return r.getUser(ctx, eq)
}
