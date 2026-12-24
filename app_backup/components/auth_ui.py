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
    st.title("CleanCart Analytics")
    st.caption("From raw sales files to trusted dashboards")

    tab_in, tab_up = st.tabs(["Sign in", "Sign up"])

    # ---------------- SIGN IN ----------------
    with tab_in:
        with st.form("login"):
            u = st.text_input("Username")
            p = st.text_input("Password", type="password")
            submitted = st.form_submit_button("Sign in", type="primary")

        if submitted:
            try:
                ok, message, user = _auth().login(u.strip(), p)

                if ok and user:
                    user["role"] = str(user["role"]).upper()
                    st.session_state["user"] = user
                    st.rerun()
                else:
                    st.error(message)

            except Exception as e:
                st.error(str(e) or "Sign in failed.")

        st.caption("Demo accounts: admin / operator / analyst / viewer.")

    # ---------------- SIGN UP ----------------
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
                st.warning(
                    "Password rules not met:\n"
                    + "\n".join(f"- {x}" for x in problems)
                )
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