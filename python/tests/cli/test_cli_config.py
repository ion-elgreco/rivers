"""CLI tests for configuration strategies."""

import importlib
import re
from pathlib import Path
from uuid import uuid4

import pytest
import typer
from typer.testing import CliRunner

from rivers._core.storage import Storage
from rivers.cli import app
from rivers.testing import memory_storage

from rivers.cli.config import (
    RIVERS_TOML_NAMES,
    DaemonConfig,
    ModuleConfig,
    RiversConfig,
    ServerConfig,
    StorageConfig,
    SyntheticConfig,
    _find_toml,
)


def _make_rivers_toml(tmp_path: Path, name: str = "rivers.toml", **sections) -> Path:
    """Write a minimal rivers.toml at 'tmp_path / name' and return its path."""
    lines = []
    for section, values in sections.items():
        lines.append(f"[{section}]")
        for k, v in values.items():
            lines.append(f"{k} = {_toml_value(v)}")
        lines.append("")
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines))
    return path


def _make_pyproject_toml(tmp_path: Path, **sections) -> Path:
    """Write a minimal pyproject.toml under `tmp_path' and return its path."""
    lines = []
    for section, values in sections.items():
        lines.append(f"[tool.rivers.{section}]")
        for k, v in values.items():
            lines.append(f"{k} = {_toml_value(v)}")
        lines.append("")
    (tmp_path / "pyproject.toml").write_text("\n".join(lines))

    return tmp_path / "pyproject.toml"


def _toml_value(v):
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, str):
        return f'"{v}"'
    return str(v)


# ---------------------------------------------------------------------------
# _find_toml
# ---------------------------------------------------------------------------


class TestFindToml:
    def test_finds_file_in_start_directory(self, tmp_path):
        (tmp_path / "rivers.toml").touch()
        assert (
            _find_toml("rivers.toml", start_path=tmp_path) == tmp_path / "rivers.toml"
        )

    def test_finds_file_in_parent_directory(self, tmp_path):
        child_path = tmp_path / "a" / "b"
        child_path.mkdir(parents=True)
        (tmp_path / "rivers.toml").touch()
        assert (
            _find_toml("rivers.toml", start_path=child_path) == tmp_path / "rivers.toml"
        )

    def test_returns_none_when_not_found(self, tmp_path):
        assert _find_toml("rivers.toml", start_path=tmp_path) is None

    def test_prefers_closer_directory(self, tmp_path):
        child_path = tmp_path / "a"
        child_path.mkdir()
        (tmp_path / "rivers.toml").touch()
        (child_path / "rivers.toml").touch()
        assert (
            _find_toml("rivers.toml", start_path=child_path)
            == child_path / "rivers.toml"
        )

    @pytest.mark.parametrize("name", RIVERS_TOML_NAMES)
    def test_finds_each_rivers_toml_location(self, tmp_path, name):
        _make_rivers_toml(tmp_path, name)
        assert _find_toml(*RIVERS_TOML_NAMES, start_path=tmp_path) == tmp_path / name

    def test_names_are_tried_in_order_within_a_directory(self, tmp_path):
        for name in RIVERS_TOML_NAMES:
            _make_rivers_toml(tmp_path, name)
        found = _find_toml(*RIVERS_TOML_NAMES, start_path=tmp_path)
        assert found == tmp_path / "rivers.toml"

        (tmp_path / "rivers.toml").unlink()
        found = _find_toml(*RIVERS_TOML_NAMES, start_path=tmp_path)
        assert found == tmp_path / ".config" / "rivers.toml"

    def test_closer_config_dir_beats_parent_rivers_toml(self, tmp_path):
        child_path = tmp_path / "a"
        _make_rivers_toml(tmp_path)
        _make_rivers_toml(child_path, "config/rivers.toml")
        found = _find_toml(*RIVERS_TOML_NAMES, start_path=child_path)
        assert found == child_path / "config" / "rivers.toml"

    def test_skips_directory_with_the_file_name(self, tmp_path):
        (tmp_path / "rivers.toml").mkdir()
        assert _find_toml("rivers.toml", start_path=tmp_path) is None

    def test_defaults_to_current_working_directory(self, tmp_path, monkeypatch):
        child_path = tmp_path / "a"
        _make_rivers_toml(child_path)
        monkeypatch.chdir(child_path)
        assert _find_toml("rivers.toml") == child_path / "rivers.toml"


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------


class TestDefaultConfigValues:
    def test_default_config_values(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)  # ensure no stray TOML files are picked up
        cfg = RiversConfig()
        assert cfg.module == ModuleConfig()
        assert cfg.module.path is None
        assert cfg.module.repo_var == "repo"
        assert cfg.storage == StorageConfig()
        assert cfg.storage.path == ".rivers/storage/"
        assert cfg.storage.endpoint is None
        assert cfg.storage.url is None
        assert cfg.server == ServerConfig()
        assert cfg.server.host == "127.0.0.1"
        assert cfg.server.port == 3000
        assert cfg.server.grpc_port == 3001
        assert cfg.daemon == DaemonConfig()
        assert cfg.daemon.no_daemon is False
        assert cfg.synthetic == SyntheticConfig()
        assert cfg.synthetic.size is None


# ---------------------------------------------------------------------------
# Init (direct kwargs) – highest priority
# ---------------------------------------------------------------------------


class TestInitSettings:
    """Direct constructor arguments must win over every other source."""

    def test_init_override_defaults(self, tmp_path, monkeypatch):
        """A value supplied at construction time overrides the field default."""
        monkeypatch.chdir(tmp_path)
        cfg = RiversConfig(server=ServerConfig(port=9999))
        assert cfg.server.port == 9999

    def test_init_overrides_env(self, tmp_path, monkeypatch):
        """Constructur kwargs beat a matching ``RIVERS_*`` environment variable."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_SERVER_PORT", "8888")
        cfg = RiversConfig(server=ServerConfig(port=9999))
        assert cfg.server.port == 9999

    def test_init_overrides_rivers_toml(self, tmp_path, monkeypatch):
        """Constructor kwargs beat a value defined in ``rivers.toml``."""
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(tmp_path, server={"port": 7777})
        cfg = RiversConfig(server=ServerConfig(port=9999))
        assert cfg.server.port == 9999

    def test_init_overrides_pyproject_toml(self, tmp_path, monkeypatch):
        """Constructor kwargs beat a value defined in ``pyproject.toml``."""
        monkeypatch.chdir(tmp_path)
        _make_pyproject_toml(tmp_path, server={"port": 6666})
        cfg = RiversConfig(server=ServerConfig(port=9999))
        assert cfg.server.port == 9999


# ---------------------------------------------------------------------------
# Environment variables
# ---------------------------------------------------------------------------


class TestEnvSettings:
    """``RIVERS_<SECTION>_<FIELD>`` env vars are applied after init kwargs."""

    def test_nested_env_var_sets_server_port(self, tmp_path, monkeypatch):
        """``RIVERS_SERVER_PORT`` is mapped to ``cfg.server.port``."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_SERVER_PORT", "4242")
        cfg = RiversConfig()
        assert cfg.server.port == 4242

    def test_nested_env_var_sets_module_path(self, tmp_path, monkeypatch):
        """``RIVERS_MODULE_PATH`` is mapped to ``cfg.module.path``."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_MODULE_PATH", "my.module")
        cfg = RiversConfig()
        assert cfg.module.path == "my.module"

    def test_nested_env_var_sets_storage_endpoint(self, tmp_path, monkeypatch):
        """``RIVERS_STORAGE_ENDPOINT`` is mapped to ``cfg.storage.endpoint``."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_STORAGE_ENDPOINT", "http://localhost:8000")
        cfg = RiversConfig()
        assert cfg.storage.endpoint == "http://localhost:8000"

    def test_nested_env_var_sets_storage_url(self, tmp_path, monkeypatch):
        """``RIVERS_STORAGE_URL`` is mapped to ``cfg.storage.url``."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_STORAGE_URL", "postgres://db/rivers")
        cfg = RiversConfig()
        assert cfg.storage.url == "postgres://db/rivers"

    def test_top_level_collision_env_var_is_ignored(self, tmp_path, monkeypatch):
        """Bare top-level names like ``RIVERS_MODULE`` are filtered out."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RIVERS_MODULE", "should_be_ignored")
        cfg = RiversConfig()
        assert isinstance(cfg.module, ModuleConfig)

    def test_env_overrides_rivers_toml(self, tmp_path, monkeypatch):
        """An env var takes priority over the same field in ``rivers.toml``."""
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(tmp_path, server={"port": 5555})
        monkeypatch.setenv("RIVERS_SERVER_PORT", "6666")
        cfg = RiversConfig()
        assert cfg.server.port == 6666

    def test_env_overrides_pyproject_toml(self, tmp_path, monkeypatch):
        """An env var takes priority over the same field in ``pyproject.toml``."""
        monkeypatch.chdir(tmp_path)
        _make_pyproject_toml(tmp_path, server={"port": 4444})
        monkeypatch.setenv("RIVERS_SERVER_PORT", "6666")
        cfg = RiversConfig()
        assert cfg.server.port == 6666

    def test_unrelated_env_vars_are_ignored(self, tmp_path, monkeypatch):
        """Env vars without the ``RIVERS_`` prefix have no effect on config."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("UNRELATED_VAR", "something")
        cfg = RiversConfig()
        assert cfg.server.port == 3000


# ---------------------------------------------------------------------------
# rivers.toml
# ---------------------------------------------------------------------------


class TestRiversToml:
    """``rivers.toml`` values are applied when no higher-priority source sets a field.

    The file is discovered by walking upward from ``cwd``, so tests use
    ``monkeypatch.chdir`` to control which directory is treated as the project root.
    """

    def test_reads_module_config(self, resolved_tmp_path):
        """Module path and repo_var are loaded from ``[module]``."""
        _make_rivers_toml(
            resolved_tmp_path, module={"path": "demo.repo", "repo_var": "my_repo"}
        )
        cfg = RiversConfig()
        assert cfg.module.path == "demo.repo"
        assert cfg.module.repo_var == "my_repo"

    def test_reads_server_config(self, resolved_tmp_path):
        """Host, port, and grpc_port are loaded from ``[server]``."""
        _make_rivers_toml(
            resolved_tmp_path,
            server={"host": "0.0.0.0", "port": 8080, "grpc_port": 8081},
        )
        cfg = RiversConfig()
        assert cfg.server.host == "0.0.0.0"
        assert cfg.server.port == 8080
        assert cfg.server.grpc_port == 8081

    def test_reads_storage_config(self, resolved_tmp_path):
        """Storage path, remote endpoint and URL are loaded from ``[storage]``."""
        _make_rivers_toml(
            resolved_tmp_path,
            storage={
                "path": "/data/storage",
                "endpoint": "http://db:8000",
                "url": "postgres://db/rivers",
            },
        )
        cfg = RiversConfig()
        assert cfg.storage.path == "/data/storage"
        assert cfg.storage.endpoint == "http://db:8000"
        assert cfg.storage.url == "postgres://db/rivers"

    def test_reads_daemon_no_daemon(self, resolved_tmp_path):
        """The ``no_daemon`` boolean flag is loaded from ``[daemon]``."""
        _make_rivers_toml(resolved_tmp_path, daemon={"no_daemon": True})
        cfg = RiversConfig()
        assert cfg.daemon.no_daemon is True

    def test_toml_in_parent_directory_is_discovered(self, tmp_path, monkeypatch):
        """A ``rivers.toml`` in an ancestor directory is found via upward walk."""
        subdir = tmp_path / "project" / "src"
        subdir.mkdir(parents=True)
        _make_rivers_toml(tmp_path, server={"port": 7070})
        monkeypatch.chdir(subdir)
        cfg = RiversConfig()
        assert cfg.server.port == 7070

    @pytest.mark.parametrize("name", [".config/rivers.toml", "config/rivers.toml"])
    def test_config_directory_in_monorepo_root_is_discovered(
        self, tmp_path, monkeypatch, name
    ):
        """A monorepo root's ``.config/`` or ``config/`` file reaches each project."""
        project = tmp_path / "projects" / "a"
        project.mkdir(parents=True)
        _make_rivers_toml(tmp_path, name, server={"port": 7171})
        monkeypatch.chdir(project)
        cfg = RiversConfig()
        assert cfg.server.port == 7171


# ---------------------------------------------------------------------------
# User-level rivers.toml
# ---------------------------------------------------------------------------


class TestUserConfig:
    """``$XDG_CONFIG_HOME/rivers/rivers.toml`` (default ``~/.config``) supplies
    defaults below every project-level source."""

    def test_reads_user_config(self, user_config_dir):
        _make_rivers_toml(user_config_dir, "rivers/rivers.toml", server={"port": 6060})
        cfg = RiversConfig()
        assert cfg.server.port == 6060

    def test_defaults_to_home_config(self, tmp_path_factory, monkeypatch):
        home = tmp_path_factory.mktemp("home")
        monkeypatch.delenv("XDG_CONFIG_HOME")
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setenv("USERPROFILE", str(home))
        _make_rivers_toml(home, ".config/rivers/rivers.toml", server={"port": 6161})
        cfg = RiversConfig()
        assert cfg.server.port == 6161

    @pytest.mark.parametrize("project_file", ["rivers.toml", "pyproject.toml"])
    def test_project_config_beats_user_config(
        self, resolved_tmp_path, user_config_dir, project_file
    ):
        """Project files win per key; keys they leave out fall through."""
        _make_rivers_toml(
            user_config_dir,
            "rivers/rivers.toml",
            server={"port": 6060, "grpc_port": 6061},
        )
        if project_file == "rivers.toml":
            _make_rivers_toml(resolved_tmp_path, server={"port": 1111})
        else:
            _make_pyproject_toml(resolved_tmp_path, server={"port": 1111})
        cfg = RiversConfig()
        assert cfg.server.port == 1111
        assert cfg.server.grpc_port == 6061

    def test_env_beats_user_config(self, user_config_dir, monkeypatch):
        _make_rivers_toml(user_config_dir, "rivers/rivers.toml", server={"port": 6060})
        monkeypatch.setenv("RIVERS_SERVER_PORT", "6666")
        cfg = RiversConfig()
        assert cfg.server.port == 6666


# ---------------------------------------------------------------------------
# Explicit rivers.toml path (--config / RIVERS_CONFIG)
# ---------------------------------------------------------------------------


class TestExplicitConfig:
    """An explicit path replaces the discovered ``rivers.toml``; it is not
    merged with it. ``pyproject.toml`` and the user-level file still apply."""

    @pytest.fixture
    def explicit(self, tmp_path_factory):
        return _make_rivers_toml(
            tmp_path_factory.mktemp("explicit"), "custom.toml", server={"port": 3333}
        )

    @pytest.fixture(params=["from_cli", "env"])
    def load(self, request, monkeypatch):
        def load(path: Path) -> RiversConfig:
            if request.param == "from_cli":
                return RiversConfig.from_cli(config=path)
            monkeypatch.setenv("RIVERS_CONFIG", str(path))
            return RiversConfig()

        return load

    def test_replaces_discovered_rivers_toml(self, resolved_tmp_path, explicit, load):
        _make_rivers_toml(resolved_tmp_path, server={"port": 1111, "grpc_port": 2222})
        cfg = load(explicit)
        assert cfg.server.port == 3333
        assert cfg.server.grpc_port == 3001

    def test_pyproject_and_user_config_still_apply(
        self, resolved_tmp_path, user_config_dir, explicit, load
    ):
        _make_pyproject_toml(resolved_tmp_path, server={"grpc_port": 4444})
        _make_rivers_toml(user_config_dir, "rivers/rivers.toml", server={"host": "h"})
        cfg = load(explicit)
        assert cfg.server.port == 3333
        assert cfg.server.grpc_port == 4444
        assert cfg.server.host == "h"

    def test_env_var_beats_explicit_file(self, explicit, load, monkeypatch):
        monkeypatch.setenv("RIVERS_SERVER_PORT", "6666")
        assert load(explicit).server.port == 6666

    def test_inline_text_stands_in_for_the_file(self, resolved_tmp_path, monkeypatch):
        """A step pod in another cluster cannot mount the chart's rivers.toml,
        so it is handed the file's text. Like an explicit path, the text
        replaces a discovered rivers.toml."""
        _make_rivers_toml(resolved_tmp_path, server={"port": 1111, "grpc_port": 2222})
        monkeypatch.setenv("RIVERS_CONFIG_INLINE", "[server]\nport = 5555\n")
        cfg = RiversConfig()
        assert cfg.server.port == 5555
        assert cfg.server.grpc_port == 3001

    def test_env_var_beats_inline_text(self, monkeypatch):
        monkeypatch.setenv("RIVERS_CONFIG_INLINE", "[server]\nport = 5555\n")
        monkeypatch.setenv("RIVERS_SERVER_PORT", "6666")
        assert RiversConfig().server.port == 6666

    def test_explicit_file_beats_inline_text(self, explicit, load, monkeypatch):
        monkeypatch.setenv("RIVERS_CONFIG_INLINE", "[server]\nport = 5555\n")
        assert load(explicit).server.port == 3333

    def test_missing_file_raises(self, resolved_tmp_path, load):
        with pytest.raises(FileNotFoundError, match="missing.toml"):
            load(resolved_tmp_path / "missing.toml")

    def test_from_cli_beats_env_var(self, resolved_tmp_path, explicit, monkeypatch):
        monkeypatch.setenv("RIVERS_CONFIG", str(resolved_tmp_path / "missing.toml"))
        assert RiversConfig.from_cli(config=explicit).server.port == 3333


# ---------------------------------------------------------------------------
# pyproject.toml
# ---------------------------------------------------------------------------


class TestPyprojectToml:
    """``pyproject.toml`` values are read from the ``[tool.rivers.*]`` tables.

    This source is only used when neither init kwargs, env vars, nor
    ``rivers.toml`` supply a value for a given field.
    """

    def test_reads_module_config(self, resolved_tmp_path):
        """Module path is loaded from ``[module]``."""
        _make_pyproject_toml(resolved_tmp_path, module={"path": "pkg.repo"})
        cfg = RiversConfig()
        assert cfg.module.path == "pkg.repo"

    def test_reads_server_port(self, resolved_tmp_path):
        """Server port is loaded from ``[tool.rivers.server]``."""
        _make_pyproject_toml(resolved_tmp_path, server={"port": 5050})
        cfg = RiversConfig()
        assert cfg.server.port == 5050

    def test_pyproject_in_parent_directory_is_discovered(self, tmp_path, monkeypatch):
        """A ``pyproject.toml`` in an ancestor directory is found via upward walk."""
        subdir = tmp_path / "nested"
        subdir.mkdir()
        _make_pyproject_toml(tmp_path, server={"port": 4040})
        monkeypatch.chdir(subdir)
        cfg = RiversConfig()
        assert cfg.server.port == 4040


# ---------------------------------------------------------------------------
# Source priority: rivers.toml beats pyproject.toml
# ---------------------------------------------------------------------------


class TestSourcePriority:
    """Verify the full source-priority chain end-to-end.

    Expected order (highest → lowest):

    1. Init kwargs
    2. ``RIVERS_*`` environment variables
    3. ``rivers.toml`` (``--config``/``RIVERS_CONFIG``, else discovered)
    4. ``pyproject.toml``
    5. User-level ``rivers.toml``
    """

    def test_rivers_toml_takes_priority_over_pyproject(self, tmp_path, monkeypatch):
        """When both TOML files exist, ``rivers.toml`` wins for the same field."""
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(tmp_path, server={"port": 1111})
        _make_pyproject_toml(tmp_path, server={"port": 2222})
        cfg = RiversConfig()
        assert cfg.server.port == 1111

    def test_partial_override_merges_correctly(self, tmp_path, monkeypatch):
        """Fields not set in ``rivers.toml`` fall through to ``pyproject.toml``.

        Pydantic-settings applies sources field-by-field, so a field absent
        from the higher-priority source should still be filled in by the next
        source in the chain rather than left at its default.
        """
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(tmp_path, server={"port": 1111})
        _make_pyproject_toml(tmp_path, server={"grpc_port": 9090})
        cfg = RiversConfig()
        assert cfg.server.port == 1111
        assert cfg.server.grpc_port == 9090


class TestFromCli:
    """``RiversConfig.from_cli`` — the flat CLI args → nested config adapter.

    This is the seam ``rivers dev`` uses; every flat flag must land on its
    nested group, and unset flags (``None``) must leave lower-precedence
    sources (env/TOML) in charge.
    """

    def test_all_flags_map_to_nested_groups(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = RiversConfig.from_cli(
            module="a.b.c",
            repo_var="my_repo",
            host="0.0.0.0",
            port=4000,
            grpc_port=4001,
            no_daemon=True,
            synthetic="1k",
        )
        assert cfg.module.path == "a.b.c"
        assert cfg.module.repo_var == "my_repo"
        assert cfg.server.host == "0.0.0.0"
        assert cfg.server.port == 4000
        assert cfg.server.grpc_port == 4001
        assert cfg.daemon.no_daemon is True
        assert cfg.synthetic.size == "1k"

    def test_omitted_flags_fall_back_to_defaults(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        cfg = RiversConfig.from_cli(module="a.b.c")
        assert cfg.module.path == "a.b.c"
        assert cfg.module.repo_var == "repo"
        assert cfg.server.host == "127.0.0.1"
        assert cfg.server.port == 3000
        assert cfg.storage.path == ".rivers/storage/"
        assert cfg.daemon.no_daemon is False
        assert cfg.synthetic.size is None

    def test_no_flags_matches_plain_construction(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        assert RiversConfig.from_cli() == RiversConfig()

    def test_flag_overrides_toml_but_sibling_keys_survive(self, tmp_path, monkeypatch):
        """A flag replaces only its own key: siblings in the same TOML group
        and untouched groups deep-merge through."""
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(
            tmp_path,
            module={"path": "toml.mod", "repo_var": "toml_repo"},
            server={"port": 5555},
        )
        cfg = RiversConfig.from_cli(module="cli.mod")
        assert cfg.module.path == "cli.mod"
        assert cfg.module.repo_var == "toml_repo"
        assert cfg.server.port == 5555

    def test_unset_bool_flag_leaves_toml_value(self, tmp_path, monkeypatch):
        """``no_daemon=None`` (flag not passed) must not clobber a TOML
        ``no_daemon = true``; an explicit ``False`` must."""
        monkeypatch.chdir(tmp_path)
        _make_rivers_toml(tmp_path, daemon={"no_daemon": True})
        assert RiversConfig.from_cli().daemon.no_daemon is True
        assert RiversConfig.from_cli(no_daemon=False).daemon.no_daemon is False


# ---------------------------------------------------------------------------
# Root command: every subcommand takes the configured values
# ---------------------------------------------------------------------------

runner = CliRunner()

REPO_MODULE = """
import rivers as rs


@rs.Asset(name="tiny")
def tiny() -> int:
    return 1


pipeline = rs.CodeRepository(assets=[tiny])
"""

_WRITERS = {"rivers.toml": _make_rivers_toml, "pyproject.toml": _make_pyproject_toml}


@pytest.fixture(params=list(_WRITERS))
def write_config(request, resolved_tmp_path):
    """Write the sections to a ``rivers.toml`` or to ``pyproject.toml``."""
    return lambda **sections: _WRITERS[request.param](resolved_tmp_path, **sections)


@pytest.fixture
def repo_module(resolved_tmp_path):
    """A module in the cwd whose repository is named ``pipeline``."""
    name = f"cfg_mod_{uuid4().hex[:8]}"
    (resolved_tmp_path / f"{name}.py").write_text(REPO_MODULE)
    importlib.invalidate_caches()
    return name


class TestDefaultMap:
    def _default_map(self) -> dict:
        return RiversConfig().default_map(typer.main.get_command(app))

    def test_holds_the_configured_values_per_command(self, write_config):
        write_config(
            module={"path": "m", "repo_var": "r"},
            storage={"path": "s", "endpoint": "ws://e", "url": "postgres://u"},
        )
        default_map = self._default_map()

        assert default_map["materialize"] == {
            "module": "m",
            "repo_var": "r",
            "storage_path": "s",
            "surreal_endpoint": "ws://e",
            "storage_url": "postgres://u",
        }
        assert default_map["pools"]["list"] == {"storage_path": "s"}
        assert default_map["queue"]["list"] == {"storage_path": "s"}
        assert default_map["db"]["migrate"] == {
            "storage_path": "s",
            "surreal_endpoint": "ws://e",
            "storage_url": "postgres://u",
        }

    def test_model_defaults_stay_out(self, write_config):
        write_config(module={"path": "m"})
        default_map = self._default_map()

        assert default_map["materialize"] == {"module": "m"}
        assert default_map["db"]["migrate"] == {}

    def test_server_and_daemon_tables_reach_no_command(self, write_config):
        write_config(
            server={"host": "127.0.0.1", "grpc_port": 9999},
            daemon={"no_daemon": True},
        )
        default_map = self._default_map()

        assert default_map["serve"] == {}
        assert default_map["dev"] == {}

    def test_env_values_are_configured_values(self, monkeypatch):
        monkeypatch.setenv("RIVERS_STORAGE_PATH", "from_env")
        assert self._default_map()["pools"]["list"] == {"storage_path": "from_env"}


@pytest.fixture
def opened(monkeypatch):
    """Record the store each command opens. Every store is in memory: a new
    store on disk syncs each migration commit, which is slow on Windows."""
    calls = []

    def record(kind):
        def open_store(target=None, **_options):
            calls.append((kind, target))
            return memory_storage()

        return staticmethod(open_store)

    kinds = (
        "memory",
        "embedded",
        "connect",
        "open",
        "_scratch",
        "migrate_embedded",
        "migrate_remote",
        "migrate",
    )
    stub = type(
        "_Storage",
        (),
        {
            **{kind: record(kind) for kind in kinds},
            "redact_url": staticmethod(Storage.redact_url),
        },
    )
    for module in ("_common", "pools", "run_queue", "db"):
        monkeypatch.setattr(f"rivers.cli.{module}.Storage", stub)
    return calls


class TestRootConfig:
    def test_materialize_takes_module_and_storage(
        self, write_config, repo_module, opened
    ):
        write_config(
            module={"path": repo_module, "repo_var": "pipeline"},
            storage={"path": "store"},
        )

        result = runner.invoke(app, ["materialize"])

        assert result.exit_code == 0, result.output
        assert "tiny" in result.output
        assert opened == [("embedded", "store")]

    def test_materialize_keeps_the_scratch_store_without_storage(
        self, write_config, repo_module, opened
    ):
        write_config(module={"path": repo_module, "repo_var": "pipeline"})

        result = runner.invoke(app, ["materialize"])

        assert result.exit_code == 0, result.output
        assert [kind for kind, _ in opened] == ["_scratch"]

    @pytest.mark.parametrize(
        ("command", "kind"),
        [
            (["pools", "list"], "embedded"),
            (["queue", "list"], "embedded"),
            (["db", "migrate"], "migrate_embedded"),
        ],
    )
    def test_storage_commands_take_the_path(self, write_config, opened, command, kind):
        write_config(storage={"path": "store"})

        result = runner.invoke(app, command)

        assert result.exit_code == 0, result.output
        assert opened == [(kind, "store")]

    def test_flag_beats_config(self, write_config, opened):
        write_config(storage={"path": "from_config"})

        result = runner.invoke(app, ["pools", "list", "--storage-path", "from_flag"])

        assert result.exit_code == 0, result.output
        assert opened == [("embedded", "from_flag")]

    @pytest.mark.parametrize("env", [None, "ws://from_env"])
    def test_option_env_var_beats_config(self, write_config, monkeypatch, opened, env):
        write_config(storage={"endpoint": "ws://from_config"})
        if env:
            monkeypatch.setenv("RIVERS_SURREAL_ENDPOINT", env)

        result = runner.invoke(app, ["db", "migrate"])

        assert result.exit_code == 0, result.output
        assert opened == [("migrate_remote", env or "ws://from_config")]

    @pytest.mark.parametrize(
        ("command", "kind"),
        [(["materialize"], "open"), (["db", "migrate"], "migrate")],
    )
    def test_storage_url_beats_endpoint_and_path(
        self, write_config, repo_module, opened, command, kind
    ):
        write_config(
            module={"path": repo_module, "repo_var": "pipeline"},
            storage={
                "path": "store",
                "endpoint": "ws://from_config",
                "url": "postgres://rivers:secret@db/rivers",
            },
        )

        result = runner.invoke(app, command)

        assert result.exit_code == 0, result.output
        assert opened == [(kind, "postgres://rivers:secret@db/rivers")]
        if command == ["db", "migrate"]:
            # The only command here that prints its store.
            assert "(postgres://rivers:***@db/rivers)" in result.output
            assert "secret" not in result.output

    @pytest.mark.parametrize("via", ["flag", "env"])
    @pytest.mark.parametrize(
        ("command", "kind"),
        [(["materialize"], "connect"), (["db", "migrate"], "migrate_remote")],
    )
    def test_an_endpoint_of_a_stronger_source_beats_the_url_of_the_config(
        self, write_config, repo_module, monkeypatch, opened, command, kind, via
    ):
        write_config(
            module={"path": repo_module, "repo_var": "pipeline"},
            storage={"url": "postgres://rivers:secret@db/rivers"},
        )
        args = list(command)
        if via == "flag":
            args += ["--surreal-endpoint", "ws://chosen:8000"]
        else:
            monkeypatch.setenv("RIVERS_SURREAL_ENDPOINT", "ws://chosen:8000")

        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert opened == [(kind, "ws://chosen:8000")]

    def test_a_config_value_from_the_environment_beats_the_config_file(
        self, write_config, repo_module, monkeypatch, opened
    ):
        """``RIVERS_STORAGE_PATH`` reaches the command as a configured value,
        like a key of the file: it is still the stronger source."""
        write_config(
            module={"path": repo_module, "repo_var": "pipeline"},
            storage={"url": "postgres://rivers:secret@db/rivers"},
        )
        monkeypatch.setenv("RIVERS_STORAGE_PATH", "from_env")

        result = runner.invoke(app, ["materialize"])

        assert result.exit_code == 0, result.output
        assert opened == [("embedded", "from_env")]

    @pytest.mark.parametrize(
        ("args", "expected"),
        [
            (["--memory"], ("memory", None)),
            (["--storage-url", "mem://"], ("memory", None)),
            (["--storage-path", "from_flag"], ("embedded", "from_flag")),
        ],
        ids=["memory", "memory-url", "path"],
    )
    def test_a_flag_beats_the_url_of_the_environment(
        self, repo_module, monkeypatch, opened, args, expected
    ):
        monkeypatch.setenv("RIVERS_STORAGE_URL", "postgres://rivers:secret@db/rivers")

        result = runner.invoke(
            app, ["materialize", repo_module, "--repo-var", "pipeline", *args]
        )

        assert result.exit_code == 0, result.output
        assert opened == [expected]

    @pytest.mark.parametrize(
        ("args", "flags"),
        [
            (
                [
                    "--storage-url",
                    "postgres://db/rivers",
                    "--surreal-endpoint",
                    "ws://e",
                ],
                "--storage-url and --surreal-endpoint",
            ),
            (["--memory", "--storage-path", "store"], "--storage-path and --memory"),
        ],
        ids=["url-and-endpoint", "path-and-memory"],
    )
    def test_two_flags_that_name_different_stores_are_refused(
        self, repo_module, opened, args, flags
    ):
        result = runner.invoke(
            app, ["materialize", repo_module, "--repo-var", "pipeline", *args]
        )

        assert result.exit_code == 2, result.output
        assert f"{flags} name different stores; pass one of them" in _error_text(
            result.output
        )
        assert opened == []

    def test_two_flags_that_name_the_same_store_are_accepted(self, repo_module, opened):
        result = runner.invoke(
            app,
            [
                "materialize",
                repo_module,
                "--repo-var",
                "pipeline",
                "--storage-url",
                "ws://e:8000",
                "--surreal-endpoint",
                "ws://e:8000",
            ],
        )

        assert result.exit_code == 0, result.output
        assert opened == [("open", "ws://e:8000")]

    @pytest.mark.parametrize("via", ["flag", "env"])
    def test_storage_url_option_beats_config(
        self, write_config, monkeypatch, opened, via
    ):
        write_config(storage={"endpoint": "ws://from_config", "url": "postgres://cfg"})
        args = ["db", "migrate"]
        if via == "flag":
            args += ["--storage-url", "postgres://from_option"]
        else:
            monkeypatch.setenv("RIVERS_STORAGE_URL", "postgres://from_option")

        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert opened == [("migrate", "postgres://from_option")]

    def test_help_does_not_show_a_configured_storage_url(self, write_config):
        write_config(storage={"url": "postgres://rivers:secret@db/rivers"})

        result = runner.invoke(app, ["materialize", "--help"])

        assert result.exit_code == 0, result.output
        assert "--storage-url" in _plain(result.output)
        assert "secret" not in _plain(result.output)

    @pytest.mark.parametrize("via", ["flag", "env"])
    def test_explicit_config_path(self, resolved_tmp_path, monkeypatch, opened, via):
        explicit = _make_rivers_toml(
            resolved_tmp_path, "elsewhere/custom.toml", storage={"path": "explicit"}
        )
        _make_rivers_toml(resolved_tmp_path, storage={"path": "discovered"})
        args = ["pools", "list"]
        if via == "flag":
            args = ["--config", str(explicit), *args]
        else:
            monkeypatch.setenv("RIVERS_CONFIG", str(explicit))

        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert opened == [("embedded", "explicit")]

    def test_missing_config_file_fails(self, resolved_tmp_path):
        result = runner.invoke(app, ["--config", "missing.toml", "pools", "list"])
        assert isinstance(result.exception, FileNotFoundError)


PG_URL = "postgres://rivers:secret@db/rivers"


def _plain(output: str) -> str:
    """The output without the styles that a terminal gets (GitHub Actions forces them)."""
    return re.sub(r"\x1b\[[0-9;]*m", "", output)


def _error_text(output: str) -> str:
    """The text of a usage error, without the styles, the box and the line breaks."""
    return " ".join(re.sub(r"[│╭╮╰╯─]", " ", _plain(output)).split())


@pytest.mark.parametrize(
    "args",
    [
        ["materialize", "m"],
        ["run-action", "m", "purge"],
        ["backfill", "m", "-p", "p1"],
        ["backfill-status", "b", "m"],
        ["backfill-cancel", "b", "m"],
        ["dev", "m"],
        ["serve", "m"],
        ["execute", "m", "--run-id", "r"],
        ["execute-step", "m", "--step-key", "s", "--run-id", "r"],
        ["db", "status"],
        ["db", "migrate"],
    ],
    ids=lambda args: "-".join(args[:2]),
)
def test_every_command_refuses_a_url_that_is_not_a_surrealdb_endpoint(opened, args):
    result = runner.invoke(app, [*args, "--surreal-endpoint", PG_URL])

    assert result.exit_code == 2, result.output
    assert (
        "--surreal-endpoint takes a SurrealDB server (ws://, wss://, http:// or "
        "https://), not postgres://rivers:***@db/rivers; pass any other storage URL "
        "with --storage-url"
    ) in _error_text(result.output)
    assert "secret" not in _plain(result.output)
    assert opened == []


@pytest.mark.parametrize(
    ("via", "name"),
    [("env", "RIVERS_SURREAL_ENDPOINT"), ("config", "[storage] endpoint")],
)
def test_the_refusal_names_the_setting_of_the_endpoint(
    write_config, monkeypatch, opened, via, name
):
    if via == "env":
        monkeypatch.setenv("RIVERS_SURREAL_ENDPOINT", PG_URL)
    else:
        write_config(storage={"endpoint": PG_URL})

    result = runner.invoke(app, ["db", "status"])

    assert result.exit_code == 2, result.output
    assert f"{name} takes a SurrealDB server" in _error_text(result.output)
    assert opened == []
