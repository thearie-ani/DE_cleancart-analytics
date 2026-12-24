"""Login / sign-up / sign-out / role guard / admin panel.

Talks to Task 4's pipeline/auth.py. Expected functions (agree with the Task 4 owner):
    login(username, password) -> {"username": str, "role": str}   (raise or return None on failure;
                                                                    the error message is shown to the user)
    sign_up(username, password) -> None                            (raise ValueError on problems; new role = VIEWER)
    validate_password(password) -> list[str]                       (list of broken rules; empty = OK)
    list_users() -> list[dict]   (username, role, failed_attempts, locked)
    unlock_user(username) -> None
    set_role(username, role) -> None
"""
import pandas as pd
import streamlit as st

from components.config import ROLES


def _auth():
    from pipeline import auth  # imported lazily so the UI still opens if Task 4 isn't merged yet
    return auth


def current_user():
    return st.session_state.get("user")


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
                user = _auth().login(u.strip(), p)
            except Exception as e:  # wrong password, locked account, ...
                st.error(str(e) or "Sign in failed.")
            else:
                if user:
                    user["role"] = str(user["role"]).upper()
                    st.session_state["user"] = user
                    st.rerun()
                else:
                    st.error("Invalid username or password.")
        st.caption("Demo accounts: admin / operator / analyst / viewer (see README for passwords).")

    with tab_up:
        u = st.text_input("Choose a username", key="su_user")
        p = st.text_input("Choose a password", type="password", key="su_pw")
        p2 = st.text_input("Repeat password", type="password", key="su_pw2")
        if p:  # live password-rule feedback
            try:
                problems = _auth().validate_password(p)
            except Exception:
                problems = None  # auth module missing or broken: do not claim the password is fine
            if problems is None:
                st.caption("Password rules cannot be checked right now (auth module not available).")
            elif problems:
                st.warning("Password rules not met:\n" + "\n".join(f"- {x}" for x in problems))
            else:
                st.success("Password meets all rules.")
        if st.button("Create account"):
            if not u.strip():
                st.error("Username is required.")
            elif p != p2:
                st.error("Passwords do not match.")
            else:
                try:
                    _auth().sign_up(u.strip(), p)
                    st.success("Account created with the VIEWER role. You can sign in now. "
                               "An admin can upgrade your role.")
                except Exception as e:
                    st.error(str(e))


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


def require_role(user: dict, allowed: list[str]):
    if user["role"] not in allowed:
        st.error(f"🔒 Your role ({user['role']}) cannot open this page. Needs: {', '.join(allowed)}.")
        st.stop()


def admin_panel():
    a = _auth()
    users = pd.DataFrame(a.list_users())
    st.dataframe(users, hide_index=True)
    if users.empty:
        return
    c1, c2 = st.columns(2)
    with c1:
        u = st.selectbox("Unlock account", users["username"], key="unlock_user")
        if st.button("Unlock"):
            a.unlock_user(u)
            st.success(f"{u} unlocked.")
            st.rerun()
    with c2:
        u2 = st.selectbox("Change role of", users["username"], key="role_user")
        r = st.selectbox("New role", ROLES, key="role_new")
        if st.button("Set role"):
            a.set_role(u2, r)
            st.success(f"{u2} is now {r}.")
            st.rerun()