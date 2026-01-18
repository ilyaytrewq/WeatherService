-- +goose Up
CREATE TABLE IF NOT EXISTS public.users (
    tg_user_id BIGINT NULL,
    tg_chat_id BIGINT NULL,
    tg_username TEXT NULL,

    email TEXT NULL,
    password_hash TEXT NULL,

    cities TEXT[] NOT NULL DEFAULT '{}',

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
);

-- +goose StatementBegin
SELECT 'up SQL query';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT 'down SQL query';
-- +goose StatementEnd
