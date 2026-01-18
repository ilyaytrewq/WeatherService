package sqlusers

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lib/pq"

	"github.com/ilyaytrewq/WeatherServiceAPI/internal/pkg/usecases"
)

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) GetByEmail(ctx context.Context, email string) (*usecases.User, error) {
	var user usecases.User
	var cities []string

	err := s.db.QueryRowContext(ctx, `
		SELECT email, password_hash, cities
		FROM users
		WHERE email = $1
	`, email).Scan(&user.Email, &user.PasswordHash, pq.Array(&cities))
	if err == sql.ErrNoRows {
		return nil, usecases.ErrUserNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get by email: %w", err)
	}

	user.Cities = cities
	return &user, nil
}

func (s *Store) Create(ctx context.Context, user usecases.User) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO users (email, password_hash, cities)
		VALUES ($1, $2, $3)
	`, user.Email, user.PasswordHash, pq.Array(user.Cities))
	if err != nil {
		return fmt.Errorf("create user: %w", err)
	}
	return nil
}

func (s *Store) UpdateCities(ctx context.Context, email string, cities []string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE users
		SET cities = $1
		WHERE email = $2
	`, pq.Array(cities), email)
	if err != nil {
		return fmt.Errorf("update cities: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update cities: rows affected: %w", err)
	}
	if affected == 0 {
		return usecases.ErrUserNotFound
	}

	return nil
}

func (s *Store) DeleteByEmail(ctx context.Context, email string) error {
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM users
		WHERE email = $1
	`, email)
	if err != nil {
		return fmt.Errorf("delete by email: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete by email: rows affected: %w", err)
	}
	if affected == 0 {
		return usecases.ErrUserNotFound
	}

	return nil
}

func (s *Store) ListUsers(ctx context.Context) ([]usecases.User, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT email, cities
		FROM users
	`)
	if err != nil {
		return nil, fmt.Errorf("list users: %w", err)
	}
	defer rows.Close()

	var users []usecases.User
	for rows.Next() {
		var user usecases.User
		var cities []string

		if err := rows.Scan(&user.Email, pq.Array(&cities)); err != nil {
			return nil, fmt.Errorf("list users: scan: %w", err)
		}
		user.Cities = cities
		users = append(users, user)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list users: rows: %w", err)
	}

	return users, nil
}
