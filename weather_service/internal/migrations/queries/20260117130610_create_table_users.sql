-- +goose Up
CREATE TABLE IF NOT EXISTS public.users (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    tg_user_id BIGINT NULL,
    tg_chat_id BIGINT NULL,
    tg_username TEXT NULL,

    email TEXT NULL,
    password_hash TEXT NULL,

    cities TEXT[] NOT NULL DEFAULT '{}',
);

CONSTRAINT uq_app_user_tg_user_id UNIQUE (tg_user_id);

CONSTRAINT uq_app_user_email UNIQUE (email);

CONSTRAINT chk_auth_method CHECK (
  (tg_user_id IS NOT NULL)
  OR (
    email IS NOT NULL
    AND password_hash IS NOT NULL
  )
);

-- +goose StatementBegin
SELECT 'up SQL query';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT 'down SQL query';
-- +goose StatementEnd
