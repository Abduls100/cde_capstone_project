from types import SimpleNamespace

from utilities import alerts


def ctx(map_index=-1):
    ti = SimpleNamespace(dag_id="d", task_id="t", run_id="r1", try_number=3, map_index=map_index)
    return {"ti": ti, "exception": RuntimeError("boom")}


def test_message_names_dag_task_and_error():
    subject, body = alerts.build_message(ctx(map_index=9))
    assert subject == "[Airflow] FAILED: d.t[9]"
    assert "boom" in body and "r1" in body


def test_no_channel_configured_only_logs(monkeypatch, caplog):
    for name in ("SMTP_HOST", "ALERT_EMAIL_TO"):
        monkeypatch.delenv(name, raising=False)
    alerts.notify_failure(ctx())
    assert "FAILED" in caplog.text


def test_email_sent_with_starttls_and_login(monkeypatch):
    calls = []

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            calls.append(("connect", host, port))

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def starttls(self):
            calls.append("tls")

        def login(self, user, password):
            calls.append(("login", user))

        def send_message(self, message):
            calls.append(("send", message["To"]))

    for k, v in dict(
        SMTP_HOST="smtp.x", SMTP_USER="u", SMTP_PASSWORD="p", ALERT_EMAIL_TO="a@b.c"
    ).items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(alerts.smtplib, "SMTP", FakeSMTP)
    alerts.notify_failure(ctx())
    assert calls == [("connect", "smtp.x", 587), "tls", ("login", "u"), ("send", "a@b.c")]


def test_failing_channel_never_raises(monkeypatch):
    monkeypatch.setenv("SMTP_HOST", "smtp.x")
    monkeypatch.setenv("ALERT_EMAIL_TO", "a@b.c")
    monkeypatch.setattr(alerts.smtplib, "SMTP", lambda *a, **k: 1 / 0)
    alerts.notify_failure(ctx())  # must not raise, or the original failure would be masked
    alerts.notify_failure({})  # a malformed context must not raise either
