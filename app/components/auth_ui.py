"""Login / sign-up / sign-out / permission guard / admin panel, on top of Task 4's pipeline/auth.py.

pipeline.auth functions used:
    login(username, password)              -> (ok, message, user_dict | None)
    register_user(username, email, pw, role) -> (ok, message)
    validate_password(pw)                  -> list of problems
    list_users()                           -> list of dicts
    unlock_user(username, actor_role)      -> bool
    has_permission(role, action)           -> bool   (single source of truth for page access)
    SIGNUP_ROLES                           -> roles a person may pick at sign-up
"""
import pandas as pd
import streamlit as st


def _auth():
    from pipeline import auth
    return auth


def current_user():
    return st.session_state.get("user")


def can(user: dict, action: str) -> bool:
    return _auth().has_permission(user["role"], action)


def login_screen():
    st.title("🛒 CleanCart Analytics")
    st.caption("From raw sales files to trusted dashboards")
    tab_in, tab_up = st.tabs(["Sign in", "Sign up"])

    with tab_in:
        with st.form("login"):
            u = st.text_input("Username")
            p = st.text_input("Password", type="password")
            ok = st.form_submit_button("Sign in", type="primary")
        if ok:
            try:
                success, message, user = _auth().login(u.strip(), p)
            except Exception as e:  # database down, module missing, ...
                st.error(f"Sign in is not available right now: {e}")
            else:
                if success:
                    st.session_state["user"] = user
                    st.rerun()
                else:
                    st.error(message)
        st.caption("Demo accounts: admin / operator / analyst / viewer (see README for passwords).")

    with tab_up:
        try:
            roles = list(_auth().SIGNUP_ROLES)
        except Exception:
            roles = ["VIEWER"]
        u = st.text_input("Choose a username", key="su_user")
        email = st.text_input("Email", key="su_email")
        p = st.text_input("Choose a password", type="password", key="su_pw")
        p2 = st.text_input("Repeat password", type="password", key="su_pw2")
        role = st.selectbox("Account type", roles, key="su_role")
        if p:  # live password-rule feedback
            try:
                problems = _auth().validate_password(p)
            except Exception:
                problems = None  # auth module missing or broken: do not claim the password is fine
            if problems is None:
                st.caption("Password rules cannot be checked right now.")
            elif problems:
                st.warning("Password rules not met:\n" + "\n".join(f"- {x}" for x in problems))
            else:
                st.success("Password meets all rules.")
        if st.button("Create account"):
            if p != p2:
                st.error("Passwords do not match.")
            else:
                try:
                    success, message = _auth().register_user(u.strip(), email.strip(), p, role)
                except Exception as e:
                    st.error(f"Sign up is not available right now: {e}")
                else:
                    (st.success if success else st.error)(message)


def require_login() -> dict:
    """Call at the top of every page. Shows the login screen and stops if nobody is signed in."""
    user = current_user()
    if user is None:
        login_screen()
        st.stop()
    with st.sidebar:
        st.markdown(f"**👤 {user['username']}**  \n`{user['role']}`")
        if st.button("Sign out"):
            st.session_state.clear()
            st.rerun()
        st.divider()
    return user


def require_permission(user: dict, action: str):
    if not can(user, action):
        st.error(f"🔒 Your role ({user['role']}) is not allowed to open this page.")
        st.stop()


def admin_panel(user: dict):
    a = _auth()
    users = pd.DataFrame(a.list_users())
    st.dataframe(users, hide_index=True)
    if users.empty:
        return
    name = st.selectbox("Unlock account", users["username"], key="unlock_user")
    if st.button("Unlock"):
        if a.unlock_user(name, user["role"]):
            st.success(f"{name} unlocked.")
        else:
            st.error("Could not unlock this account.")
