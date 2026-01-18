package postgres

import (
	"context"

	sq "github.com/Masterminds/squirrel"
	"github.com/avito-tech/go-transaction-manager/drivers/pgxv5/v2"
	"github.com/ilyaytrewq/WeatherServiceAPI/internal/domain"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
)

var (
	ErrUserNotFound = errors.New("user not found")
)

type PostgresRepo struct {
	pool   *pgxpool.Pool
	getter *pgxv5.CtxGetter

	psql sq.StatementBuilderType
}

func NewPostgresRepo(pool *pgxpool.Pool, getter *pgxv5.CtxGetter) *PostgresRepo {
	return &PostgresRepo{
		pool:   pool,
		getter: getter,
		psql:   sq.StatementBuilder.PlaceholderFormat(sq.Dollar),
	}
}

func (r *PostgresRepo) GetByTgId(ctx context.Context, id domain.TgUserId) (*domain.User, error) {
	return r.getByTgId(ctx, id)
}

func (r *PostgresRepo) GetByEmail(ctx context.Context, email *domain.Email) (*domain.User, error) {
	return r.getByEmail(ctx, email)
}

func (r *PostgresRepo) UpsertUser(ctx context.Context, user *domain.User) (*domain.User, error) {
	return r.upsert(ctx, user)
}

func (r *PostgresRepo) DeleteUserByTgId(ctx context.Context, id domain.TgUserId) error {
	return r.deleteByTgId(ctx, id)
}

func (r *PostgresRepo) DeleteUserByEmail(ctx context.Context, email *domain.Email) error {
	return r.deleteByEmail(ctx, email)
}

func (r *PostgresRepo) q(ctx context.Context) pgxv5.Tr {
	return r.getter.DefaultTrOrDB(ctx, r.pool)
}
