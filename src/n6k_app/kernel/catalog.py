"""Expose the kernel's in-memory DataFrames as an n6k database.

The ``python`` RPC execs into the globals and ``sh`` runs a subprocess: arbitrary code,
the same capability the exec channel grants. Access control is the socket, not these ops.
"""

import logging
import os
import platform
import subprocess
import sys
import threading
from collections.abc import Iterable, Mapping
from typing import Any

import pyarrow as pa
from n6k_fusion import PythonDatabase

log = logging.getLogger(__name__)

CATALOG = "kernel"
DEFAULT_SCHEMA = "main"
METADATA_SCHEMA = "metadata"

PYTHON_RPC_SCHEMA = pa.schema([pa.field("ok", pa.bool_())])
_SH_RPC_FIELDS: "list[pa.Field[Any]]" = [
    pa.field("returncode", pa.int64()),
    pa.field("stdout", pa.string()),
    pa.field("stderr", pa.string()),
]
SH_RPC_SCHEMA = pa.schema(_SH_RPC_FIELDS)
RPCS = ("python", "sh")

_KERNEL_FIELDS: "list[pa.Field[Any]]" = [
    pa.field("language", pa.string()),
    pa.field("python_version", pa.string()),
    pa.field("python_version_short", pa.string()),
    pa.field("implementation", pa.string()),
    pa.field("executable", pa.string()),
    pa.field("platform", pa.string()),
    pa.field("system", pa.string()),
    pa.field("machine", pa.string()),
    pa.field("pid", pa.int64()),
    pa.field("cwd", pa.string()),
]
KERNEL_SCHEMA = pa.schema(_KERNEL_FIELDS)
_VARS_FIELDS: "list[pa.Field[Any]]" = [
    pa.field("name", pa.string()),
    pa.field("type", pa.string()),
    pa.field("scope", pa.string()),
    pa.field("is_dataframe", pa.bool_()),
    pa.field("summary", pa.string()),
]
VARS_SCHEMA = pa.schema(_VARS_FIELDS)


def _is_dataframe(value: Any) -> bool:
    """True for a pandas DataFrame, without importing pandas: the runtime venv may not have it."""
    cls = type(value)
    module = getattr(cls, "__module__", "") or ""
    return cls.__name__ == "DataFrame" and module.split(".", 1)[0] == "pandas"


def _to_arrow(df: Any) -> pa.Table:
    return pa.Table.from_pandas(df)


def _is_noise(name: str) -> bool:
    return name.startswith("__") and name.endswith("__")


def _type_name(value: Any) -> str:
    cls = type(value)
    module = getattr(cls, "__module__", "") or ""
    qual = getattr(cls, "__qualname__", cls.__name__)
    if module in ("", "builtins"):
        return qual
    return f"{module}.{qual}"


def _safe_summary(value: Any, limit: int = 120) -> str:
    """A short description that never raises."""
    try:
        if _is_dataframe(value):
            shape = getattr(value, "shape", None)
            if shape is not None:
                return f"DataFrame{tuple(shape)}"
        if isinstance(value, (str, bytes, list, tuple, dict, set, frozenset)):
            return f"{type(value).__name__} len={len(value)}"
        text = repr(value)
    except Exception:
        return "<unrepresentable>"
    text = text.replace("\n", " ")
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    return text


class Namespaces:
    """Later namespaces win on name collision."""

    def __init__(self, *namespaces: Mapping[str, Any]) -> None:
        self.namespaces = namespaces

    def frames(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for ns in self.namespaces:
            for name, value in ns.items():
                if _is_dataframe(value):
                    out[name] = value
        return out

    def frame(self, table: str) -> Any:
        for ns in reversed(self.namespaces):
            value = ns.get(table)
            if value is not None and _is_dataframe(value):
                return value
        raise KeyError(table)

    def collect_vars(self) -> list[dict[str, Any]]:
        last = len(self.namespaces) - 1
        seen: dict[str, dict[str, Any]] = {}
        for idx, ns in enumerate(self.namespaces):
            scope = "local" if idx == last else "global"
            for name, value in ns.items():
                if _is_noise(name):
                    continue
                seen[name] = {
                    "name": name,
                    "type": _type_name(value),
                    "scope": scope,
                    "is_dataframe": _is_dataframe(value),
                    "summary": _safe_summary(value),
                }
        return list(seen.values())


def kernel_table() -> pa.Table:
    data: dict[str, list[Any]] = {
        "language": ["python"],
        "python_version": [sys.version],
        "python_version_short": [platform.python_version()],
        "implementation": [platform.python_implementation()],
        "executable": [sys.executable],
        "platform": [platform.platform()],
        "system": [platform.system()],
        "machine": [platform.machine()],
        "pid": [os.getpid()],
        "cwd": [os.getcwd()],
    }
    return pa.table(data, schema=KERNEL_SCHEMA)


def vars_table(namespaces: Namespaces) -> pa.Table:
    rows = namespaces.collect_vars()
    return pa.table({field.name: [r[field.name] for r in rows] for field in VARS_SCHEMA}, schema=VARS_SCHEMA)


def _sh(command: str) -> pa.Table:
    """A non-zero exit is reported in ``returncode``, not raised."""
    proc = subprocess.run(command, shell=True, capture_output=True, text=True)
    return pa.table(
        {"returncode": [proc.returncode], "stdout": [proc.stdout], "stderr": [proc.stderr]},
        schema=SH_RPC_SCHEMA,
    )


class KernelCatalog:
    """``db`` serves ``main``: a table per DataFrame plus the ``python`` and ``sh`` RPCs, and ``metadata``.
    Tables follow the namespaces only through ``update``/``refresh``."""

    def __init__(self, namespaces: Namespaces) -> None:
        self.namespaces = namespaces
        self.db = PythonDatabase()
        self._served: set[str] = set()
        self._lock = threading.Lock()
        self.db.table(f"{METADATA_SCHEMA}.kernel", kernel_table, returns=KERNEL_SCHEMA, cache=False)
        self.db.table(f"{METADATA_SCHEMA}.vars", lambda: vars_table(namespaces), returns=VARS_SCHEMA, cache=False)
        self.db.rpc(f"{DEFAULT_SCHEMA}.python", self._python, returns=PYTHON_RPC_SCHEMA)
        self.db.rpc(f"{DEFAULT_SCHEMA}.sh", _sh, returns=SH_RPC_SCHEMA)

    def _python(self, code: str) -> pa.Table:
        target = self.namespaces.namespaces[0] if self.namespaces.namespaces else {}
        exec(compile(code, "<n6k_rpc_python>", "exec"), target)  # type: ignore[arg-type]
        self.refresh()
        return pa.table({"ok": [True]}, schema=PYTHON_RPC_SCHEMA)

    def refresh(self) -> None:
        self.update(set(self.namespaces.frames()) | self._served)

    def update(self, names: Iterable[str]) -> None:
        """Serve each of ``names`` as it is now bound: replaced if it is a DataFrame, removed if not."""
        with self._lock:
            for name in names:
                self._update(name)

    def _update(self, name: str) -> None:
        try:
            frame = self.namespaces.frame(name)
        except KeyError:
            frame = None
        if frame is not None and name in RPCS:
            log.warning("not serving DataFrame %r: %s.%s is an RPC", name, DEFAULT_SCHEMA, name)
            frame = None
        if frame is not None:
            try:
                self.db.table(
                    f"{DEFAULT_SCHEMA}.{name}",
                    lambda: _to_arrow(self.namespaces.frame(name)),
                    returns=_to_arrow(frame).schema,
                    cache=False,
                    replace=True,
                )
                self._served.add(name)
                return
            except Exception as exc:
                log.warning("not serving DataFrame %r: %s", name, exc)
        if name in self._served:
            self.db.remove_table(f"{DEFAULT_SCHEMA}.{name}")
            self._served.discard(name)
