
"""Login, signup, session management, and admin user management."""

import pandas as pd
import streamlit as st

from components.permissions import require_permission


def _auth():
    from pipeline import auth
    return auth


def current_user():
    return st.session_state.get("user")


def login_screen():
    st.title("CleanCart Analytics")
    st.caption("From raw sales files to trusted dashboards")

    tab_in, tab_up = st.tabs(["Sign in", "Sign up"])

    with tab_in:
        with st.form("login"):
            username = st.text_input("Username")
            password = st.text_input("Password", type="password")
            submitted = st.form_submit_button("Sign in", type="primary")

        if submitted:
            try:
                ok, message, user = _auth().login(
                    username.strip(), password
                )

                if ok and user:
                    user["role"] = str(user["role"]).upper()
                    st.session_state["user"] = user
                    st.rerun()
                else:
                    st.error(message)

            except Exception as exc:
                st.error(f"Sign in failed: {exc}")

        st.caption("Demo accounts: admin / operator / viewer.")

    with tab_up:
        with st.form("signup"):
            new_username = st.text_input("Choose a username")
            email = st.text_input("Email address")
            new_password = st.text_input(
                "Choose a password", type="password"
            )
            confirm_password = st.text_input(
                "Repeat password", type="password"
            )

            submitted_signup = st.form_submit_button(
                "Create account", type="primary"
            )

        if new_password:
            problems = _auth().validate_password(new_password)
            if problems:
                st.warning("\n".join(f"- {p}" for p in problems))
            else:
                st.success("Password meets all rules.")

        if submitted_signup:
            if not new_username.strip():
                st.error("Username is required.")
            elif not email.strip():
                st.error("Email is required.")
            elif new_password != confirm_password:
                st.error("Passwords do not match.")
            else:
                try:
                    ok, message = _auth().register_user(
                        new_username.strip(),
                        email.strip(),
                        new_password,
                    )
                    if ok:
                        st.success(message)
                    else:
                        st.error(message)
                except Exception as exc:
                    st.error(f"Could not create account: {exc}")


def require_login():
    """Require a signed-in user before opening a page."""

    user = current_user()

    if user is None:
        login_screen()
        st.stop()

    role = str(user.get("role", "")).upper()

    if role not in {"ADMIN", "OPERATOR", "VIEWER"}:
        st.session_state.clear()
        st.error("Your account has an unsupported role. Please sign in again.")
        st.stop()

    with st.sidebar:
        st.markdown(f"**{user['username']}**")
        st.caption(f"Role: {role}")

        if st.button("Sign out", use_container_width=True):
            st.session_state.clear()
            st.rerun()

        st.divider()

    return user


def require_role(user, allowed):
    """Compatibility helper for pages that still use role lists."""

    role = str(user.get("role", "")).upper()

    if role not in {str(r).upper() for r in allowed}:
        st.error(f"Your role ({role}) cannot access this page.")
        st.stop()


def admin_panel():
    user = current_user()
    require_permission(user, "manage_users")

    auth = _auth()
    actor_role = user["role"]

    st.subheader("User management")

    try:
        users = pd.DataFrame(auth.list_users(actor_role))
    except Exception as exc:
        st.error(f"Could not load users: {exc}")
        return

    if users.empty:
        st.info("No users found.")
        return

    st.dataframe(users, hide_index=True, use_container_width=True)

    st.divider()
    st.markdown("**Change a user's role**")

    usernames = users["username"].tolist()

    with st.form("change_user_role"):
        selected_user = st.selectbox("Select user", usernames)
        new_role = st.selectbox(
            "New role", ["ADMIN", "OPERATOR", "VIEWER"]
        )
        change = st.form_submit_button("Update role")

    if change:
        if selected_user == user["username"] and new_role != "ADMIN":
            st.error("You cannot remove your own ADMIN role here.")
        else:
            try:
                updated = auth.set_role(
                    selected_user, new_role, actor_role
                )
                if updated:
                    st.success(f"{selected_user} is now {new_role}.")
                    st.rerun()
                else:
                    st.warning("User not found.")
            except Exception as exc:
                st.error(f"Could not update role: {exc}")

    st.divider()
    st.markdown("**Unlock a user account**")

    with st.form("unlock_user"):
        unlock_name = st.selectbox(
            "Account to unlock", usernames, key="unlock_username"
        )
        unlock = st.form_submit_button("Unlock account")

    if unlock:
        try:
            if auth.unlock_user(unlock_name, actor_role):
                st.success(f"{unlock_name} has been unlocked.")
                st.rerun()
            else:
                st.warning("User not found.")
        except Exception as exc:
            st.error(f"Could not unlock account: {exc}")

    st.divider()
    st.markdown("**Enable or disable an account**")

    with st.form("account_status"):
        status_user = st.selectbox(
            "Select account", usernames, key="status_username"
        )
        active_value = st.radio(
            "Account status", ["Active", "Disabled"], horizontal=True
        )
        update_status = st.form_submit_button("Update account status")

    if update_status:
        if status_user == user["username"] and active_value == "Disabled":
            st.error("You cannot disable your own account.")
        else:
            try:
                updated = auth.set_active(
                    status_user,
                    active_value == "Active",
                    actor_role,
                )
                if updated:
                    st.success("Account status updated.")
                    st.rerun()
                else:
                    st.warning("User not found.")
            except Exception as exc:
                st.error(f"Could not update account: {exc}")
