-- Step 1: create the 4 schemas and the auth.users table
-- Safe to run many times (IF NOT EXISTS).

CREATE SCHEMA IF NOT EXISTS auth;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS auth.users (
    user_id         SERIAL PRIMARY KEY,
    username        VARCHAR(30)  NOT NULL UNIQUE
                    CHECK (char_length(username) BETWEEN 3 AND 30),
    email           VARCHAR(255) NOT NULL UNIQUE
                    CHECK (email ~* '^[^@\s]+@[^@\s]+\.[^@\s]+$'),
    password_hash   TEXT         NOT NULL,
    role            VARCHAR(10)  NOT NULL
                    CHECK (role IN ('ADMIN','OPERATOR','ANALYST','VIEWER')),
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    failed_attempts INT          NOT NULL DEFAULT 0,
    locked_until    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
