package postgres

import (
	"context"

	"github.com/pkg/errors"

	sq "github.com/Masterminds/squirrel"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
)

func (r *PostgresRepo) delete(ctx context.Context, eq sq.Eq) error {
	q := r.psql.
		Delete("users").
		Where(eq)

	sqlStr, args, err := q.ToSql()
	if err != nil {
		return errors.Wrap(err, "failed to generate delete query")
	}

	tag, err := r.q(ctx).Exec(ctx, sqlStr, args...)
	if err != nil {
		return errors.Wrap(err, "failed to execute delete query")
	}

	if tag.RowsAffected() == 0 {
		return ErrUserNotFound
	}

	return nil
}

func (r *PostgresRepo) deleteByTgId(ctx context.Context, id domain.TgUserId) error {
	eq := sq.Eq{"tg_user_id": id}
	return r.delete(ctx, eq)
}

func (r *PostgresRepo) deleteByEmail(ctx context.Context, email *domain.Email) error {
	eq := sq.Eq{"email": email}
	return r.delete(ctx, eq)
}
