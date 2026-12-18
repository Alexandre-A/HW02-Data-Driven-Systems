"""Login: a person signs in with a storage key, as with the `lake` CLI. RustFS checks the secret;
the platform stores none (P1's design, ops.tenants keeps only the access key)."""
import os
import time

import pytest

from lakehouse import crm, login, ops, tenants

pytestmark = pytest.mark.integration

ROOT = (os.getenv("RUSTFS_ROOT_USER", ""), os.getenv("RUSTFS_ROOT_PASSWORD", ""))


@pytest.fixture(scope="module")
def nike_key(pg_admin):
    try:
        admin = tenants.is_admin()
    except Exception:
        admin = False
    if not admin:
        pytest.skip("RustFS is not running, or .env does not hold the admin key")
    login.setup()
    key = tenants.add_tenant("nike") or tenants.rotate_key("nike")
    time.sleep(1)       # a new key can take a moment to be accepted
    return key


def test_setup_creates_the_crm_and_a_role_per_tenant(nike_key, pg_admin):
    login.setup()       # twice: safe at every app start
    assert pg_admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (crm.role("nike"),)).fetchone()
    assert pg_admin.execute("SELECT count(*) FROM crm.campaign_budget").fetchone()[0] > 0


def test_tenant_key_opens_a_tenant_session(nike_key):
    s = login.login("ana", *nike_key)
    try:
        assert (s.user.username, s.user.tenant, s.user.role) == ("ana", "nike", "analyst")
        assert {r[0] for r in s.run("SELECT DISTINCT tenant_id FROM silver_campaign_budget").rows} == {"nike"}
    finally:
        s.close()


def test_root_key_opens_an_admin_session(nike_key):
    s = login.login("admin", *ROOT)
    try:
        assert (s.user.tenant, s.user.role) == (None, "admin")
    finally:
        s.close()


def test_sign_out_releases_the_leases_and_can_run_twice(nike_key, pg_admin):
    from lakehouse import leases

    s = login.login("ana", *nike_key)
    who = leases.holder(s.con)
    pg_admin.execute("INSERT INTO ops.delta_leases (holder, source, zone, version, expires_at) "
                     "VALUES (%s, 'kpis', 'nike', 0, now() + interval '10 minutes') ON CONFLICT DO NOTHING", (who,))
    s.close()
    s.close()                                     # a double click on Sign out
    assert pg_admin.execute("SELECT count(*) FROM ops.delta_leases WHERE holder = %s", (who,)).fetchone()[0] == 0


@pytest.mark.parametrize("who", ["wrong secret", "unknown key", "admin key, wrong secret", "bad username"])
def test_bad_logins_are_refused(nike_key, who):
    username, key = {
        "wrong secret": ("ana", (nike_key[0], "not-the-secret")),
        "unknown key": ("ana", ("tenant-nobody", "x")),
        "admin key, wrong secret": ("admin", (ROOT[0], "not-the-secret")),
        "bad username": ("ana; DROP", nike_key),
    }[who]
    with pytest.raises(login.LoginFailed):
        login.login(username, *key)


def test_refused_login_does_not_say_which_part_was_wrong(nike_key):
    messages = set()
    for key in [(nike_key[0], "not-the-secret"), ("tenant-nobody", "x")]:
        with pytest.raises(login.LoginFailed) as e:
            login.login("ana", *key)
        messages.add(str(e.value))
    assert len(messages) == 1
