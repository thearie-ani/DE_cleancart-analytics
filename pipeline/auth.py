"""Authentication helpers for CleanCart Analytics (Rules 15-18)."""
import hashlib
import hmac
import os
import re
import secrets
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import RealDictCursor

MAX_FAILED_ATTEMPTS = 5      # Rule 17
LOCK_MINUTES = 15
PBKDF2_ITERATIONS = 200_000
ROLES = ("ADMIN", "OPERATOR", "ANALYST", "VIEWER")
SIGNUP_ROLES = ("VIEWER", "ANALYST")   # self sign-up can never create ADMIN/OPERATOR

# Rule 18: which role may do which action
PERMISSIONS = {
    "view_dashboards":   {"ADMIN", "OPERATOR", "ANALYST", "VIEWER"},
    "view_quality":      {"ADMIN", "OPERATOR", "ANALYST"},
    "download_rejected": {"ADMIN", "OPERATOR", "ANALYST"},
    "upload_run":        {"ADMIN", "OPERATOR"},
    "view_raw_airflow":  {"ADMIN", "OPERATOR", "ANALYST"},
    "edit_mappings":     {"ADMIN", "OPERATOR"},
    "manage_users":      {"ADMIN"},
}

DEMO_USERS = [
    ("admin",    "admin@cleancart.local",    "Admin@1234",    "ADMIN"),
    ("operator", "operator@cleancart.local", "Operator@1234", "OPERATOR"),
    ("analyst",  "analyst@cleancart.local",  "Analyst@1234",  "ANALYST"),
    ("viewer",   "viewer@cleancart.local",   "Viewer@1234",   "VIEWER"),
]


# ---------- database helper ----------
@contextmanager
def db():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "cleancart_dw"),
        user=os.getenv("POSTGRES_USER", "cleancart"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me_in_env"),
    )
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------- password hashing (PBKDF2) ----------
def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iters, salt_hex, hash_hex = stored.split("$")
        digest = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), bytes.fromhex(salt_hex), int(iters)
        )
        return hmac.compare_digest(digest.hex(), hash_hex)
    except (ValueError, TypeError):
        return False


# ---------- validation (returns a list of problems; empty list = OK) ----------
def validate_username(username: str) -> list[str]:
    if not (3 <= len(username) <= 30):
        return ["Username must be 3-30 characters."]
    return []


def validate_email(email: str) -> list[str]:
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return ["Email format is not valid."]
    return []


def validate_password(password: str) -> list[str]:
    problems = []
    if len(password) < 8:
        problems.append("Password must be at least 8 characters.")
    if not re.search(r"[A-Z]", password):
        problems.append("Password needs an uppercase letter.")
    if not re.search(r"[a-z]", password):
        problems.append("Password needs a lowercase letter.")
    if not re.search(r"\d", password):
        problems.append("Password needs a number.")
    if not re.search(r"[^A-Za-z0-9]", password):
        problems.append("Password needs a symbol (e.g. @ # $ !).")
    return problems


# ---------- sign-up / login / unlock ----------
def register_user(username, email, password, role="VIEWER"):
    """Returns (ok, message)."""
    if role not in SIGNUP_ROLES:
        return False, "Self sign-up only allows VIEWER or ANALYST."
    problems = (validate_username(username) + validate_email(email)
                + validate_password(password))
    if problems:
        return False, " ".join(problems)
    try:
        with db() as cur:
            cur.execute(
                "INSERT INTO auth.users (username, email, password_hash, role) "
                "VALUES (%s, %s, %s, %s)",
                (username, email, hash_password(password), role),
            )
    except psycopg2.errors.UniqueViolation:
        return False, "Username or email is already taken."
    return True, "Account created. You can sign in now."


def login(username, password):
    """Returns (ok, message, user_dict_or_None)."""
    with db() as cur:
        cur.execute(
            "SELECT *, (locked_until IS NOT NULL AND locked_until > NOW()) AS is_locked "
            "FROM auth.users WHERE username = %s",
            (username,),
        )
        user = cur.fetchone()
        if user is None:
            return False, "Invalid username or password.", None
        if not user["is_active"]:
            return False, "This account is disabled.", None
        if user["is_locked"]:
            return False, "Account is locked. Try later or ask an Admin to unlock it.", None

        if verify_password(password, user["password_hash"]):
            cur.execute(
                "UPDATE auth.users SET failed_attempts = 0, locked_until = NULL "
                "WHERE user_id = %s", (user["user_id"],))
            return True, "Welcome!", {
                "user_id": user["user_id"], "username": user["username"],
                "email": user["email"], "role": user["role"],
            }

        attempts = user["failed_attempts"] + 1
        if attempts >= MAX_FAILED_ATTEMPTS:
            cur.execute(
                "UPDATE auth.users SET failed_attempts = 0, "
                "locked_until = NOW() + (%s * INTERVAL '1 minute') WHERE user_id = %s",
                (LOCK_MINUTES, user["user_id"]))
            return False, f"Too many wrong passwords. Locked for {LOCK_MINUTES} minutes.", None
        cur.execute("UPDATE auth.users SET failed_attempts = %s WHERE user_id = %s",
                    (attempts, user["user_id"]))
        left = MAX_FAILED_ATTEMPTS - attempts
        return False, f"Invalid username or password. {left} attempt(s) left.", None


def unlock_user(username, actor_role) -> bool:
    """Admin action. Returns True if a user was unlocked."""
    if not has_permission(actor_role, "manage_users"):
        raise PermissionError("Only an ADMIN can unlock accounts.")
    with db() as cur:
        cur.execute(
            "UPDATE auth.users SET failed_attempts = 0, locked_until = NULL "
            "WHERE username = %s", (username,))
        return cur.rowcount == 1


def list_users():
    with db() as cur:
        cur.execute(
            "SELECT username, email, role, is_active, failed_attempts, locked_until "
            "FROM auth.users ORDER BY user_id")
        return cur.fetchall()


def has_permission(role: str, action: str) -> bool:
    return role in PERMISSIONS.get(action, set())


def seed_demo_users():
    """Create the 4 demo accounts (safe to run many times)."""
    with db() as cur:
        for username, email, password, role in DEMO_USERS:
            cur.execute(
                "INSERT INTO auth.users (username, email, password_hash, role) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (username) DO NOTHING",
                (username, email, hash_password(password), role),
            )


if __name__ == "__main__":
    seed_demo_users()
    print("Demo users seeded:", [u["username"] for u in list_users()])
