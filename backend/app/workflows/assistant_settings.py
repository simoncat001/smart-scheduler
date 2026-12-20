"""Local operator settings shared by all API workers."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import ipaddress
import json
import os
from pathlib import Path
import stat
import tempfile
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from app.assistant_runtime.errors import AssistantConfigurationError


_FIELDS = {"model": 256, "base_url": 2048, "api_key": 4096, "database_url": 4096}


@dataclass(frozen=True)
class EffectiveSettings:
    base_url: str
    model: str
    api_key: str | None = field(repr=False)
    database_url: str | None = field(repr=False)


def _read(path):
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except FileNotFoundError:
        return {}
    with os.fdopen(fd, "r", encoding="utf-8") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > 32768 or (os.name == "posix" and info.st_mode & 0o077):
            raise ValueError("配置文件权限或类型异常")
        data = json.load(stream)
        if not isinstance(data, dict) or any(k not in _FIELDS or not isinstance(v, str) for k, v in data.items()):
            raise ValueError("配置文件格式无效")
        return data


def effective_assistant_settings(settings):
    try:
        overrides = _read(settings.assistant_settings_path) if settings.assistant_settings_path else {}
    except (OSError, ValueError):
        raise AssistantConfigurationError("本地助手配置读取失败，请检查文件权限和格式。") from None
    return EffectiveSettings(**{k: overrides.get(k, getattr(settings, "assistant_" + k)) for k in _FIELDS})


@contextmanager
def _write_lock(path):
    fd = os.open(str(path) + ".lock", os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _write(path, changes):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with _write_lock(path):
        data = {**_read(path), **changes}
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as temp:
            name = temp.name
            try:
                json.dump(data, temp, ensure_ascii=False)
                temp.flush()
                os.fsync(temp.fileno())
                temp.close()
                os.replace(name, path)
            finally:
                Path(name).unlink(missing_ok=True)


def _loopback(value, testing=False):
    if value == "localhost" or (testing and value in {"testclient", "testserver"}):
        return True
    try:
        addr = ipaddress.ip_address(value)
        return addr.is_loopback or bool(getattr(addr, "ipv4_mapped", None) and addr.ipv4_mapped.is_loopback)
    except ValueError:
        return False


def _authority(value, testing):
    if any(c in value for c in "/\\@#?,"):
        return False
    parsed = urlsplit("//" + value)
    _ = parsed.port
    return _loopback(parsed.hostname, testing)


def _local(request):
    peer = request.client.host if request.client else ""
    testing = peer == "testclient"
    if not _loopback(peer, testing):
        return False
    try:
        headers = request.headers
        if len(headers.getlist("host")) != 1 or not _authority(headers["host"], testing):
            return False
        for value in headers.getlist("x-forwarded-for") + headers.getlist("x-real-ip"):
            if not all(_loopback(item.strip()) for item in value.split(",")):
                return False
        if any(not _authority(v, testing) for v in headers.getlist("x-forwarded-host")) or "forwarded" in headers:
            return False
        origins = headers.getlist("origin")
        if origins:
            parsed = urlsplit(origins[0])
            if len(origins) != 1 or parsed.scheme not in ("http", "https") or parsed.path or parsed.query or parsed.fragment:
                return False
            if not _authority(parsed.netloc, testing):
                return False
            public_host = headers.get("x-forwarded-host", headers["host"])
            public = urlsplit("//" + public_host)
            default_port = 443 if parsed.scheme == "https" else 80
            if parsed.hostname != public.hostname or (parsed.port or default_port) != (public.port or default_port):
                return False
        return not (headers.get("sec-fetch-site") == "cross-site" and not origins)
    except (TypeError, ValueError):
        return False


def _valid_base(value):
    try:
        parts = urlsplit(value)
        _ = parts.port
        return bool(parts.scheme in ("http", "https") and parts.hostname and not parts.username and
                    parts.password is None and not parts.query and not parts.fragment and "\\" not in value)
    except ValueError:
        return False


def _backend(url):
    if not url:
        return None
    try:
        name = make_url(url).get_backend_name()
        return "postgresql" if name == "postgres" else name
    except (ArgumentError, ValueError):
        return None


def _public(settings, editable):
    if not editable:
        return {"base_url": "", "model": "", "api_key_configured": False, "database_configured": False,
                "database_backend": None, "backend_database_backend": None, "editable": False}
    current = effective_assistant_settings(settings)
    active_backend = _backend(settings.database_url)
    target = _backend(current.database_url) or (active_backend if active_backend in {"sqlite", "postgresql"} else None)
    return {"base_url": current.base_url if _valid_base(current.base_url) else "", "model": current.model,
            "api_key_configured": bool(current.api_key), "database_configured": bool(target),
            "database_backend": target, "backend_database_backend": active_backend, "editable": bool(settings.assistant_settings_path)}


def register_assistant_settings(router):
    @router.get("/workflow-assistant/settings")
    def read(request: Request):
        try:
            return _public(request.app.state.settings, _local(request))
        except AssistantConfigurationError as exc:
            raise HTTPException(503, str(exc)) from None

    @router.put("/workflow-assistant/settings")
    async def write(request: Request):
        if not _local(request):
            raise HTTPException(403, "请在服务所在机器的本地页面配置助手。")
        settings = request.app.state.settings
        if not settings.assistant_settings_path:
            raise HTTPException(503, "请配置助手设置文件路径。")
        try:
            # Parse locally so rejected sensitive inputs cannot appear in a validation error response.
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > 32768:
                    raise HTTPException(413, "设置内容过长")
                body.extend(chunk)
            values = json.loads(body)
            if not isinstance(values, dict) or set(values) - _FIELDS.keys():
                raise ValueError
            changes = {}
            for key, value in values.items():
                if not isinstance(value, str) or len(value) > _FIELDS[key]:
                    raise ValueError
                if value.strip():
                    if any(ord(c) < 32 for c in value.strip()):
                        raise ValueError
                    changes[key] = value.strip()
            if "base_url" in changes and not _valid_base(changes["base_url"]):
                raise ValueError
            if "database_url" in changes:
                url = make_url(changes["database_url"])
                if url.drivername not in {"postgres", "postgresql", "postgresql+psycopg"} or not url.database:
                    raise ValueError
        except (UnicodeError, ArgumentError, ValueError):
            raise HTTPException(422, "请检查地址、模型名称和 PostgreSQL 连接配置。") from None
        try:
            if changes:
                _write(Path(settings.assistant_settings_path), changes)
            return _public(settings, True)
        except (OSError, ValueError, AssistantConfigurationError):
            raise HTTPException(503, "保存本地配置失败，请检查设置文件权限和格式。") from None
