
"""Central role-based permissions for CleanCart Analytics."""

import streamlit as st


ROLE_PERMISSIONS = {
    "ADMIN": {
        "view_dashboard",
        "view_datasets",
        "upload_data",
        "run_pipeline",
        "view_pipeline",
        "view_quality",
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
        "view_quality",
    },

    "VIEWER": {
        "view_dashboard",
        "view_datasets",
        "view_pipeline",
        "view_quality",
    },
}


def get_role(user):
    """Return the user's normalized role."""
    if not user:
        return None

    if isinstance(user, dict):
        role = user.get("role")
    else:
        role = user

    return str(role).strip().upper() if role else None


def has_permission(user, permission):
    """Check whether a user has a specific permission."""
    role = get_role(user)

    if role not in ROLE_PERMISSIONS:
        return False

    return permission in ROLE_PERMISSIONS[role]


def require_permission(user, permission):
    """Stop the current Streamlit page if access is denied."""
    if not has_permission(user, permission):
        st.error("Access denied. You do not have permission to perform this action.")
        st.stop()


def is_admin(user):
    return get_role(user) == "ADMIN"


def is_operator(user):
    return get_role(user) == "OPERATOR"


def is_viewer(user):
    return get_role(user) == "VIEWER"
