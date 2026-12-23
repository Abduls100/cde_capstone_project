import stat

import pytest

from utilities.dbt import runner


def stub(tmp_path, body):
    path = tmp_path / "dbt"
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return str(path)


def test_build_env_sets_credentials_and_keeps_artifacts_out_of_project():
    env = runner.build_env({"PATH": "/bin"}, "host", "pw")
    assert env["REDSHIFT_HOST"] == "host" and env["REDSHIFT_PASSWORD"] == "pw"
    assert (
        env["DBT_TARGET_PATH"].startswith("/tmp")
        and env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
    )
    assert env["PATH"] == "/bin"


def test_run_passes_env_and_args_to_dbt(tmp_path, caplog):
    dbt = stub(tmp_path, 'echo "args=$@ host=$REDSHIFT_HOST"\n')
    caplog.set_level("INFO")
    runner.run(["build"], {"REDSHIFT_HOST": "h"}, cwd=str(tmp_path), dbt_bin=dbt)
    assert "args=build host=h" in caplog.text


def test_run_fails_the_task_on_nonzero_exit(tmp_path):
    dbt = stub(tmp_path, "exit 2\n")
    with pytest.raises(RuntimeError, match="exited with code 2"):
        runner.run(["build"], {}, cwd=str(tmp_path), dbt_bin=dbt)


def test_password_is_not_logged(tmp_path, caplog):
    dbt = stub(tmp_path, "echo ok\n")
    caplog.set_level("INFO")
    runner.run(["build"], runner.build_env({}, "h", "SECRET-PW"), cwd=str(tmp_path), dbt_bin=dbt)
    assert "SECRET-PW" not in caplog.text
