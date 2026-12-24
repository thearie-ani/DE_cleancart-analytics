
"""Central role-based access control for CleanCart Analytics."""

import streamlit as st

ROLE_PERMISSIONS = {
    "ADMIN": {
        "view_dashboard",
        "view_datasets",
        "upload_data",
        "run_pipeline",
        "view_pipeline",
        "view_raw",
        "view_quality",
        "download_rejected",
        "manage_users",
        "manage_roles",
        "manage_settings",
        "manage_warehouse",
    },
    "OPERATOR": {
        "view_dashboard",
        "view_datasets",
        "upload_data",
        "run_pipeline",
        "view_pipeline",
        "view_raw",
        "view_quality",
        "download_rejected",
    },
    "VIEWER": {
        "view_dashboard",
        "view_datasets",
        "view_pipeline",
        "view_quality",
    },
}


def get_role(user):
    if not user:
        return None

    role = user.get("role") if isinstance(user, dict) else user
    return str(role).strip().upper() if role else None


def has_permission(user, permission):
    role = get_role(user)
    return permission in ROLE_PERMISSIONS.get(role, set())


def require_permission(user, permission):
    if not has_permission(user, permission):
        st.error("Access denied. Your role cannot perform this action.")
        st.stop()


def is_admin(user):
    return get_role(user) == "ADMIN"


def is_operator(user):
    return get_role(user) == "OPERATOR"


def is_viewer(user):
    return get_role(user) == "VIEWER"
