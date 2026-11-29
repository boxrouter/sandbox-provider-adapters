"""BoxRouter's hosting rules for an adapter that runs in BoxRouter's service.

`check_code.py <id> ...` checks `providers/<id>/src/**/*.py`, `check_code.py --changed --base <ref>`
checks every provider folder that HEAD changes since the merge base with `<ref>`, and
`check_code.py --path <folder>` checks one provider folder anywhere. It parses the source with
`ast` and never imports or runs it. It prints one line per failure,
`<id>: <path>:<line>: <rule>: <detail>`, and exits 1 on any failure.

It also reads the folder's `pyproject.toml` and file names, so that building the wheel and starting
the service run nothing but the reviewed source.

The rules are `import`, `builtin`, `introspection`, `network`, `process`, `import_time`, `host` and
`build` (REVIEW.md items 2-4). They refuse what an adapter has no reason to write; they are not a
sandbox, and review still reads for what a static check cannot see.
"""

import argparse
import ast
import importlib
import importlib.util
import inspect
import os
import re
import subprocess
import sys
import tomllib
import warnings
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlsplit

import yaml
from check_provider import SPEC_SOURCE, changed_paths, cloud_owned

# -- rule 1, import --------------------------------------------------------------------------

STDLIB = frozenset(
    """__future__ abc asyncio base64 binascii bisect codecs collections collections.abc contextlib
    copy dataclasses datetime decimal email.utils enum fractions functools hashlib heapq hmac
    ipaddress itertools json math numbers operator posixpath re secrets shlex statistics string
    struct textwrap time typing urllib.parse uuid zlib io types""".split()
)
# Parents of an allowed dotted module: usable only to reach that module.
STDLIB_PARENTS = frozenset({"email", "urllib"})
ONLY_NAMES = {"io": {"BytesIO", "StringIO"}, "types": {"MappingProxyType"}}
SPS = "sandbox_provider_spec"
SPS_V1 = "sandbox_provider_spec.v1"
# Public names of `sandbox_provider_spec.v1` are its classes and constants (upper case) and these
# functions; every lower-case rest is a submodule or reads files and installed packages.
SPS_FUNCTIONS = frozenset(
    """discovery_digest report_subject error_from_json error_to_json from_json to_json
    within""".split()
)
SPS_REFUSED = frozenset({"HttpProvider", "serve"})
# Importable files that `ast` cannot read.
BINARY_SUFFIXES = frozenset(".so .pyd .pyc .pyo .pyw .dll .dylib .zip .egg .whl .pyz".split())
# Names that reach the machine through a module that is allowed (`uuid.os.environ`). Refused as an
# attribute or an imported name on anything.
REFUSED_REACH = frozenset(
    "os sys subprocess socket ssl ctypes importlib builtins environ environb getenv putenv".split()
)
# Functions of allowed modules that read or write files or read the environment.
REFUSED_IN_MODULE = {
    "codecs": {"open", "register", "register_error"},
    "email.utils": {"make_msgid"},  # asks DNS for the host name
    "posixpath": set(
        """exists lexists isfile isdir islink ismount isjunction isdevdrive getsize getmtime
        getatime getctime samefile sameopenfile samestat realpath expandvars expanduser""".split()
    ),
    "uuid": {"getnode", "uuid1"},
}

# -- rule 2, builtin -------------------------------------------------------------------------

BUILTINS = frozenset(
    """eval exec compile __import__ open getattr setattr delattr globals locals vars dir
    breakpoint input print exit quit help __builtins__ __loader__ __spec__ __file__ __path__
    __build_class__ __dict__""".split()
)

# -- rule 3, introspection -------------------------------------------------------------------

DUNDERS = frozenset(
    """__init__ __aenter__ __aexit__ __enter__ __exit__ __aiter__ __anext__ __iter__ __next__
    __name__ __qualname__ __doc__""".split()
)
FRAMES = frozenset(
    """tb_frame tb_next f_globals f_locals f_builtins f_back f_code gi_frame cr_frame ag_frame
    co_code gi_code cr_code ag_code f_trace""".split()
)
# Library calls that do what rules 2 and 3 refuse: attribute access by string, evaluation of a
# string annotation, or a way into another task's frames.
REFLECTION = frozenset(
    """attrgetter methodcaller Formatter get_type_hints ForwardRef singledispatch
    singledispatchmethod update_wrapper get_stack print_stack get_coro all_tasks
    sourcehook""".split()
)
FORMAT_WALK = re.compile(r"\{[\w.\[\]]*(\.|\[)__\w+")

# -- rule 4, network -------------------------------------------------------------------------

NETWORK = frozenset(
    """open_connection open_unix_connection start_server start_unix_server create_connection
    create_unix_connection create_datagram_endpoint create_server create_unix_server getaddrinfo
    getnameinfo sock_connect sock_accept sock_recv sock_recv_into sock_sendall sock_sendto
    sock_recvfrom sock_sendfile connect_read_pipe connect_write_pipe add_reader
    add_writer""".split()
)
HTTPX_REFUSED = frozenset(
    """Client HTTPTransport AsyncHTTPTransport MockTransport WSGITransport ASGITransport get post
    put patch delete head options request stream NetRCAuth create_ssl_context main""".split()
)
WEBSOCKETS_REFUSED = frozenset("serve server unix_serve unix_connect sync".split())
# With a second argument it copies any attribute by its name.
WRAPS = "functools.wraps"
CLIENT = "httpx.AsyncClient"
# Arguments of `httpx.AsyncClient` that route requests around `transport=`.
CLIENT_BYPASSES = frozenset({"proxy", "proxies", "mounts", "app"})

# -- rule 5, process -------------------------------------------------------------------------

PROCESS = frozenset(
    """create_subprocess_exec create_subprocess_shell subprocess_exec subprocess_shell
    run_in_executor to_thread add_signal_handler set_event_loop_policy set_default_executor fork
    system popen spawn""".split()
)
# Calls that change state every other request in the process shares.
PROCESS_STATE = frozenset(
    """chdir redirect_stdout redirect_stderr set_event_loop set_task_factory set_exception_handler
    setcontext getcontext""".split()
)
RAISES = frozenset({"SystemExit", "KeyboardInterrupt", "GeneratorExit", "BaseException"})

# -- rule 6, import_time ---------------------------------------------------------------------

IMPORT_TIME_BUILTINS = frozenset(
    """frozenset tuple set dict list int float str bytes bool range sorted len min max sum any all
    enumerate zip reversed""".split()
)
IMPORT_TIME_CALLS = frozenset(
    """decimal.Decimal re.compile datetime.timedelta types.MappingProxyType dataclasses.dataclass
    dataclasses.field typing.TypeVar typing.NamedTuple collections.namedtuple functools.cache
    functools.lru_cache functools.wraps typing.cast""".split()
)
# Decorators written without a call, which wrap a function and do no other work.
PLAIN_DECORATORS = frozenset(
    """staticmethod classmethod property abc.abstractmethod contextlib.contextmanager
    contextlib.asynccontextmanager functools.cached_property functools.total_ordering typing.final
    typing.overload""".split()
)

# -- rule 7, host ----------------------------------------------------------------------------

SCHEMES = ("http://", "https://", "ws://", "wss://")
# `ProviderInfo(id, name, docs_url)`: discovery reports this address and the adapter never connects
# to it, so listing its host in `api_domains` would only widen what the transport may reach.
PROVIDER_INFO = f"{SPS_V1}.ProviderInfo"
DOCS_ARGUMENT, DOCS_KEYWORD = 2, "docs_url"

# -- rule 8, build ----------------------------------------------------------------------------

BUILD_SYSTEM = {"requires": ["hatchling==1.32.4"], "build-backend": "hatchling.build"}
ENTRY_POINT_GROUP = "sandbox_provider_spec.providers"
# Files that a build reads beside `pyproject.toml`, and what each of them can do.
BUILD_FILES = {
    "hatch_build.py": "a build hook",
    "setup.py": "a build script",
    "hatch.toml": "overrides [tool.hatch]",
    "uv.toml": "configures the build",
    ".python-version": "can name a program that the build runs",
    ".python-versions": "can name a program that the build runs",
}
# What local tools leave in a folder; a file there counts only when git tracks it.
LOCAL_DIRECTORIES = frozenset(".venv __pycache__ .pytest_cache .ruff_cache .mypy_cache".split())

_MISSING = object()


class Module:
    """One parsed source file of the adapter's package."""

    def __init__(self, name: str, package: str, relative: str, tree: ast.Module) -> None:
        self.name = name
        self.package = package  # the package that relative imports start from
        self.relative = relative
        self.tree = tree
        self.bindings: dict[str, set[str]] = {}  # imported name -> dotted origins
        self.paths: set[str] = set()  # module paths that an import statement names
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    self._bind(alias.asname or root, alias.name if alias.asname else root)
                    self.paths |= prefixes(alias.name)
            elif isinstance(node, ast.ImportFrom):
                source = self.source_of(node)
                if source is None:
                    continue
                self.paths |= prefixes(source)
                for alias in node.names:
                    if alias.name != "*":
                        self._bind(alias.asname or alias.name, f"{source}.{alias.name}")
        assigned = {
            target.id
            for node in tree.body
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign)
            for target in targets_of(node)
            if isinstance(target, ast.Name)
        }
        self.assigned = assigned | {
            node.target.id for node in ast.walk(tree) if isinstance(node, ast.NamedExpr)
        }
        self.defs = {
            node.name
            for node in tree.body
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
        } - self.assigned

    def _bind(self, name: str, origin: str) -> None:
        self.bindings.setdefault(name, set()).add(origin)

    def source_of(self, node: ast.ImportFrom) -> str | None:
        """The absolute module of a `from` import; None when a relative one leaves the package."""
        if not node.level:
            return node.module
        parts = self.package.split(".")
        if node.level > len(parts):
            return None
        base = parts[: len(parts) - node.level + 1]
        return ".".join(base + ([node.module] if node.module else []))


def prefixes(dotted: str) -> set[str]:
    parts = dotted.split(".")
    return {".".join(parts[: i + 1]) for i in range(len(parts))}


def targets_of(node: ast.Assign | ast.AnnAssign | ast.AugAssign) -> list[ast.expr]:
    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
    return [name for target in targets for name in ast.walk(target) if isinstance(name, ast.Name)]


def chain_of(node: ast.AST) -> tuple[str, list[str]] | None:
    """`a.b.c` as ("a", ["b", "c"]); None when the expression does not start at a name."""
    attributes: list[str] = []
    while isinstance(node, ast.Attribute):
        attributes.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    return node.id, attributes[::-1]


class Adapter:
    """The checks of one adapter package."""

    def __init__(self, package: str, domains: list[str]) -> None:
        self.package = package
        self.domains = [d.lower().rstrip(".") for d in domains]
        self.dependencies: set[str] = set()  # import names its allowlist entry adds
        self.modules: dict[str, Module] = {}
        self.failures: set[tuple[str, int, str, str]] = set()

    def fail(self, module: Module, node: ast.AST, rule: str, detail: str) -> None:
        self.failures.add((module.relative, getattr(node, "lineno", 1), rule, detail))

    def own(self, dotted: str) -> bool:
        return dotted == self.package or dotted.startswith(f"{self.package}.")

    def resolve(self, dotted: str, seen: frozenset[str] = frozenset()) -> set[str]:
        """Follow names that the package's own modules re-export to where they come from."""
        if not self.own(dotted) or dotted in seen:
            return {dotted}
        parts = dotted.split(".")
        for end in range(len(parts), 0, -1):
            module = self.modules.get(".".join(parts[:end]))
            if module is None:
                continue
            rest = parts[end:]
            if not rest or rest[0] not in module.bindings:
                break
            return {
                found
                for origin in module.bindings[rest[0]]
                for found in self.resolve(".".join([origin, *rest[1:]]), seen | {dotted})
            }
        return {dotted}

    def origins(self, module: Module, node: ast.AST) -> set[str]:
        """Where `a.b.c` comes from, when `a` is an imported name; otherwise nothing."""
        chain = chain_of(node)
        if chain is None:
            return set()
        root, attributes = chain
        return {
            found
            for bound in module.bindings.get(root, ())
            for found in self.resolve(".".join([bound, *attributes]))
        }

    # -- names and paths ----------------------------------------------------------------------

    def importable(self, name: str) -> bool:
        """Whether `import <name>` or `from <name> import ...` is allowed (rule 1)."""
        if self.own(name) or name in STDLIB or name == SPS_V1:
            return True
        parts = name.split(".")
        if parts[0] != "httpx" and parts[0] not in self.dependencies:
            return False
        return not any(part.startswith("_") for part in parts)

    def check_name(self, module: Module, node: ast.AST, name: str) -> None:
        """An attribute, or a name imported from a module."""
        if name.startswith("__") and name.endswith("__"):
            if name not in DUNDERS:
                self.fail(module, node, "introspection", f"attribute {name}")
        elif name in FRAMES or name in REFLECTION:
            self.fail(module, node, "introspection", f"attribute {name}")
        elif name in NETWORK:
            self.fail(module, node, "network", f"attribute {name}")
        elif name in PROCESS or name in PROCESS_STATE:
            self.fail(module, node, "process", f"attribute {name}")
        elif name in REFUSED_REACH:
            self.fail(module, node, "import", f"reaches {name}")

    def check_path(self, module: Module, node: ast.AST, dotted: str) -> bool:
        """Check a dotted path that starts at an import; return whether it names a module."""
        parts = dotted.split(".")
        root = parts[0]
        if dotted == "time.sleep":
            self.fail(module, node, "process", "time.sleep blocks the event loop")
        if root in STDLIB or root in STDLIB_PARENTS:
            return self._check_stdlib(module, node, parts)
        if root == SPS:
            return self._check_sps(module, node, parts)
        if root == "httpx" or root in self.dependencies:
            return self._check_dependency(module, node, parts)
        return False  # the import itself has failed

    def _check_stdlib(self, module: Module, node: ast.AST, parts: list[str]) -> bool:
        current = parts[0]
        for part in parts[1:]:
            dotted = f"{current}.{part}"
            if current in STDLIB_PARENTS:
                if dotted not in STDLIB:
                    self.fail(module, node, "import", f"{dotted} is not an allowed module")
                    return False
                current = dotted
                continue
            if part.startswith("__"):
                return False  # check_name judges dunders
            if current in ONLY_NAMES and part not in ONLY_NAMES[current]:
                allowed = ", ".join(sorted(ONLY_NAMES[current]))
                self.fail(module, node, "import", f"from {current} only {allowed}, not {part}")
                return False
            if part.startswith("_") or part in REFUSED_IN_MODULE.get(current, ()):
                self.fail(module, node, "import", f"{dotted} is refused")
                return False
            if not _names_module(current, part):
                return False  # an object: what follows are its attributes
            if dotted not in STDLIB:
                self.fail(module, node, "import", f"{dotted} is a module that is not allowed")
                return False
            current = dotted
        return True

    def _check_sps(self, module: Module, node: ast.AST, parts: list[str]) -> bool:
        if len(parts) < 3:
            if len(parts) == 2 and parts[1] != "v1":
                self.fail(module, node, "import", f"{'.'.join(parts)} is refused")
            return True
        name = parts[2]
        public = name[0].isupper() or name in SPS_FUNCTIONS
        if parts[1] != "v1" or name in SPS_REFUSED or not (public or name.startswith("__")):
            self.fail(module, node, "import", f"{'.'.join(parts[:3])} is refused")
        return False

    def _check_dependency(self, module: Module, node: ast.AST, parts: list[str]) -> bool:
        for end in range(2, len(parts) + 1):
            part, dotted = parts[end - 1], ".".join(parts[:end])
            if part.startswith("__") or (end > 2 and parts[end - 2][:1].isupper()):
                return False  # a dunder, or an attribute of a class
            if part.startswith("_"):
                self.fail(module, node, "import", f"{dotted} is private")
            elif part in sys.stdlib_module_names and dotted not in module.paths:
                self.fail(module, node, "import", f"{dotted} reaches the module {part}")
            if parts[0] == "httpx" and end == 2 and part in HTTPX_REFUSED:
                self.fail(module, node, "network", f"{dotted} is refused: use the AsyncClient")
            if parts[0] == "websockets" and part in WEBSOCKETS_REFUSED:
                self.fail(module, node, "network", f"{dotted} is refused")
        dotted = ".".join(parts)
        return len(parts) == 1 or dotted in module.paths

    # -- one file ------------------------------------------------------------------------------

    def check_module(self, module: Module) -> None:
        nodes = list(ast.walk(module.tree))
        inner = {id(n.value) for n in nodes if isinstance(n, ast.Attribute)}
        calls = {id(n.func): n for n in nodes if isinstance(n, ast.Call)}
        annotations = {
            id(part)
            for n in nodes
            for annotation in (getattr(n, "annotation", None), getattr(n, "returns", None))
            if isinstance(annotation, ast.AST)
            for part in ast.walk(annotation)
        }
        # The text pieces of an f-string are read with the whole of it; a string inside one of its
        # expressions is read on its own.
        pieces = {
            id(part.format_spec if isinstance(part, ast.FormattedValue) else part)
            for n in nodes
            if isinstance(n, ast.JoinedStr)
            for part in n.values
        }
        documentation = {
            id(argument)
            for n in calls.values()
            if self.origins(module, n.func) == {PROVIDER_INFO}
            for argument in [
                *n.args[DOCS_ARGUMENT : DOCS_ARGUMENT + 1],
                *(k.value for k in n.keywords if k.arg == DOCS_KEYWORD),
            ]
        }
        for node in nodes:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if not self.importable(alias.name):
                        self.fail(module, node, "import", f"{alias.name} is not allowed")
            elif isinstance(node, ast.ImportFrom):
                self._check_import_from(module, node)
            elif isinstance(node, ast.Name) and node.id in BUILTINS:
                self.fail(module, node, "builtin", node.id)
            elif isinstance(node, ast.Attribute):
                self.check_name(module, node, node.attr)
            elif isinstance(node, ast.MatchClass):
                for name in node.kwd_attrs:  # `case C(name=x)` reads the attribute
                    self.check_name(module, node, name)
            elif isinstance(node, ast.Raise):
                self._check_raise(module, node)
            elif isinstance(node, ast.Subscript) and not isinstance(node.ctx, ast.Load):
                self._check_change(module, node.value)
            elif isinstance(node, ast.Constant | ast.JoinedStr) and id(node) not in pieces:
                self._check_string(module, node, id(node) in documentation)
            if isinstance(node, ast.Attribute) and not isinstance(node.ctx, ast.Load):
                self._check_change(module, node)
            if isinstance(node, ast.Name | ast.Attribute) and id(node) not in inner:
                self._check_chain(module, node, calls.get(id(node)), id(node) in annotations)
        self._check_import_time(module, module.tree.body, None)

    def _check_import_from(self, module: Module, node: ast.ImportFrom) -> None:
        source = module.source_of(node)
        written = "." * node.level + (node.module or "")
        if source is None or (node.level and not self.own(source)):
            self.fail(module, node, "import", f"{written} leaves the package")
            return
        for alias in node.names:
            dotted = f"{source}.{alias.name}"
            if alias.name == "*":
                self.fail(module, node, "import", f"from {written} import * hides the names")
            elif not (self.importable(source) or dotted in STDLIB):
                self.fail(module, node, "import", f"{source} is not allowed")
            else:
                self.check_name(module, node, alias.name)
                for origin in self.resolve(dotted):
                    self.check_path(module, node, origin)

    def _check_chain(
        self, module: Module, node: ast.expr, call: ast.Call | None, annotation: bool
    ) -> None:
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            return
        for origin in self.origins(module, node):
            if self.own(origin):
                continue
            if self.check_path(module, node, origin):
                detail = f"the module {origin} may only be used as {origin}.<name>"
                self.fail(module, node, "import", detail)
            if origin == WRAPS and call is not None and (len(call.args) != 1 or call.keywords):
                self.fail(module, call, "introspection", f"{WRAPS} with more than the function")
            if origin == CLIENT and call is not None:
                self._check_client(module, call)
            elif (origin == CLIENT or origin.startswith(f"{CLIENT}.")) and not annotation:
                detail = f"{CLIENT} may only be called, or named in a type annotation"
                self.fail(module, node, "network", detail)

    def _check_client(self, module: Module, call: ast.Call) -> None:
        keywords = {k.arg: k.value for k in call.keywords}
        if not isinstance(keywords.get("transport"), ast.Name):
            self.fail(module, call, "network", f"{CLIENT} without transport=<a plain name>")
        for name in sorted(CLIENT_BYPASSES & keywords.keys()):
            self.fail(module, call, "network", f"{CLIENT} with {name}= bypasses the transport")
        if None in keywords or any(isinstance(a, ast.Starred) for a in call.args):
            self.fail(module, call, "network", f"{CLIENT} with unpacked arguments")

    def _check_change(self, module: Module, node: ast.expr) -> None:
        """Assigning to or deleting from what was imported patches it for the whole process."""
        for origin in self.origins(module, node):
            if not self.own(origin):
                self.fail(module, node, "process", f"changes the imported {origin}")

    def _check_raise(self, module: Module, node: ast.Raise) -> None:
        raised = node.exc.func if isinstance(node.exc, ast.Call) else node.exc
        if isinstance(raised, ast.Name) and raised.id in RAISES:
            self.fail(module, node, "process", f"raise {raised.id}")

    def _check_string(
        self, module: Module, node: ast.Constant | ast.JoinedStr, documentation: bool
    ) -> None:
        if isinstance(node, ast.JoinedStr):
            text = "".join(
                str(part.value) if isinstance(part, ast.Constant) else "{}" for part in node.values
            )
        elif isinstance(node.value, str):
            text = node.value
        elif isinstance(node.value, bytes):
            text = node.value.decode("latin-1")
        else:
            return
        if FORMAT_WALK.search(text):
            self.fail(module, node, "introspection", "a format field reads a dunder attribute")
        scheme = next((s for s in SCHEMES if text.lower().startswith(s)), None)
        if scheme is None or documentation or len(text) == len(scheme):
            return  # a bare scheme names no host
        authority = re.split(r"[/?#]", text[len(scheme) :], maxsplit=1)[0]
        if "{" in authority:
            return
        try:
            host = (urlsplit(text).hostname or "").rstrip(".")
        except ValueError:
            host = ""
        if not any(
            host == d.lstrip(".") or (d.startswith(".") and host.endswith(d)) for d in self.domains
        ):
            self.fail(module, node, "host", f"{host or text!r} is not in api_domains")

    # -- import time ----------------------------------------------------------------------------

    def _check_import_time(
        self, module: Module, body: list[ast.stmt], owner: ast.ClassDef | None
    ) -> None:
        future = any(
            isinstance(n, ast.ImportFrom)
            and n.module == "__future__"
            and any(a.name == "annotations" for a in n.names)
            for n in module.tree.body
        )
        for index, node in enumerate(body):
            decorators: list[ast.expr] = []
            evaluated: list[ast.expr | None] = []
            if isinstance(node, ast.Import | ast.ImportFrom | ast.Pass):
                continue
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                decorators = node.decorator_list
                arguments = node.args
                evaluated = [*arguments.defaults, *arguments.kw_defaults]
                if not future:
                    every = [
                        *arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs,
                        arguments.vararg, arguments.kwarg,
                    ]  # fmt: skip
                    evaluated += [a.annotation for a in every if a] + [node.returns]
            elif isinstance(node, ast.ClassDef):
                decorators = node.decorator_list
                evaluated = [*node.bases, *(k.value for k in node.keywords)]
                for keyword in node.keywords:
                    if keyword.arg == "metaclass":
                        self._check_callee(module, keyword.value, owner)
                self._check_import_time(module, node.body, node)
            elif isinstance(node, ast.Assign):
                evaluated = [*node.targets, node.value]
            elif isinstance(node, ast.AugAssign):
                evaluated = [node.target, node.value]
            elif isinstance(node, ast.AnnAssign):
                evaluated = [node.target, node.value, None if future else node.annotation]
            elif (
                index == 0
                and isinstance(node, ast.Expr)
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
            ):
                continue
            elif self._type_checking(module, node):
                continue
            else:
                kind = type(node).__name__
                self.fail(module, node, "import_time", f"a {kind} statement runs at import")
                continue
            for decorator in decorators:
                if isinstance(decorator, ast.Call):
                    evaluated.append(decorator)
                else:
                    self._check_callee(module, decorator, owner, decorator=True)
            for expression in evaluated:
                for call in _calls_evaluated(expression):
                    self._check_callee(module, call.func, owner)

    def _type_checking(self, module: Module, node: ast.stmt) -> bool:
        if not isinstance(node, ast.If) or node.orelse:
            return False
        return self.origins(module, node.test) == {"typing.TYPE_CHECKING"} and all(
            isinstance(n, ast.Import | ast.ImportFrom) for n in node.body
        )

    def _check_callee(
        self,
        module: Module,
        callee: ast.expr,
        owner: ast.ClassDef | None,
        decorator: bool = False,
    ) -> None:
        allowed = IMPORT_TIME_CALLS | (PLAIN_DECORATORS if decorator else frozenset())
        chain = chain_of(callee)
        if chain is not None:
            root, attributes = chain
            members = owner.body if owner else []
            # `@name.setter` on a property of the same class.
            if (
                decorator
                and attributes in (["setter"], ["deleter"])
                and any(isinstance(m, ast.FunctionDef) and m.name == root for m in members)
            ):
                return
            shadowed = {
                t.id
                for m in members
                if isinstance(m, ast.Assign | ast.AnnAssign)
                for t in targets_of(m)
                if isinstance(t, ast.Name)
            } | module.assigned
            if root not in shadowed:
                if root in module.bindings:
                    origins = self.origins(module, callee)
                    if all(self._runs_at_import(o, allowed) for o in origins):
                        return
                elif not attributes:
                    builtins = IMPORT_TIME_BUILTINS | (allowed if decorator else frozenset())
                    if root in module.defs or root in builtins:
                        return
        self.fail(module, callee, "import_time", f"{ast.unparse(callee)}(...) is called at import")

    def _runs_at_import(self, origin: str, allowed: frozenset[str]) -> bool:
        if origin in allowed:
            return True
        parent, _, name = origin.rpartition(".")
        if parent == SPS_V1:
            return True
        return parent in self.modules and name in self.modules[parent].defs


def _names_module(parent: str, name: str) -> bool:
    """Whether `<parent>.<name>` is a module, asked of the standard library itself."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        module = importlib.import_module(parent)
        value = getattr(module, name, _MISSING)
        if value is _MISSING:
            return hasattr(module, "__path__") and bool(
                importlib.util.find_spec(f"{parent}.{name}")
            )
        return inspect.ismodule(value)


def _calls_evaluated(node: ast.AST | None):
    """The calls that evaluating `node` makes; the body of a lambda waits for its own call."""
    if node is None:
        return
    if isinstance(node, ast.Call):
        yield node
    if isinstance(node, ast.Lambda):
        children = [*node.args.defaults, *node.args.kw_defaults]
    else:
        children = list(ast.iter_child_nodes(node))
    for child in children:
        yield from _calls_evaluated(child)


# -- folders ------------------------------------------------------------------------------------


def check_pyproject(pyproject: dict, provider: str, package: str) -> list[str]:
    """What in `pyproject.toml` would run or ship something other than the package's source."""
    failures = []
    if pyproject.get("build-system") != BUILD_SYSTEM:
        requires, backend = BUILD_SYSTEM["requires"], BUILD_SYSTEM["build-backend"]
        failures.append(
            f"[build-system] must be exactly requires = {requires} and build-backend = {backend!r}"
        )
    project = pyproject.get("project", {})
    for key in ("scripts", "gui-scripts", "dynamic"):
        if key in project:
            failures.append(f"project.{key} is not allowed")
    if project.get("readme", "README.md") != "README.md":
        failures.append("project.readme must be 'README.md'")
    points = project.get("entry-points", {})
    for group in sorted(points.keys() - {ENTRY_POINT_GROUP}):
        failures.append(f"entry-point group {group} is not allowed")
    entries = points.get(ENTRY_POINT_GROUP, {})
    target = re.compile(rf"{package}:[A-Za-z_]\w*")
    if list(entries) != [provider] or not target.fullmatch(str(entries.get(provider))):
        failures.append(f'{ENTRY_POINT_GROUP} must hold one entry, {provider} = "{package}:<Name>"')
    tool = pyproject.get("tool", {})
    packages = [f"src/{package}"]
    hatch = tool.get("hatch", {})
    allowed = {"build": {"targets": {"wheel": {"packages": packages}}}}
    failures += _only(hatch, allowed, "tool.hatch")
    if "wheel" not in hatch.get("build", {}).get("targets", {}):
        failures.append(f"tool.hatch.build.targets.wheel.packages must be {packages}")
    # `tool.uv` can replace the build backend or add to what the build installs.
    uv = tool.get("uv", {})
    for key in sorted(uv.keys() - {"sources"}):
        failures.append(f"tool.uv.{key} is not allowed")
    for name, source in sorted(uv.get("sources", {}).items()):
        vendored = (
            name == "sandbox-provider-spec"
            and isinstance(source, dict)
            and list(source) == ["path"]
            and SPEC_SOURCE.match(str(source["path"]))
        )
        if not vendored:
            failures.append(f"tool.uv.sources.{name} is not the vendored spec wheel")
    return failures


def _only(found: object, allowed: object, where: str) -> list[str]:
    """Hold the table `found` to the keys of `allowed`, and its values to the allowed values."""
    if not isinstance(allowed, dict):
        return [] if found == allowed else [f"{where} must be {allowed}"]
    if not isinstance(found, dict):
        return [f"{where} must be a table"]
    failures = []
    for key, value in sorted(found.items()):
        if key in allowed:
            failures += _only(value, allowed[key], f"{where}.{key}")
        else:
            failures.append(f"{where}.{key} is not allowed")
    if where.endswith(".wheel") and "packages" not in found:
        failures.append(f"{where}.packages must be {allowed['packages']}")
    return failures


def check_build(
    folder: Path, provider: str, package: str, tracked: set[Path], relative: Callable[[Path], str]
) -> set[tuple[str, int, str, str]]:
    """Rule `build`, over the whole provider folder."""
    failures: set[tuple[str, int, str, str]] = set()

    def fail(path: Path, detail: str) -> None:
        failures.add((relative(path), 1, "build", detail))

    manifest = folder / "pyproject.toml"
    try:
        pyproject = tomllib.loads(manifest.read_text())
        details = check_pyproject(pyproject, provider, package)
    except (OSError, ValueError, AttributeError, TypeError) as error:
        details = [f"pyproject.toml cannot be read: {error}"]
    for detail in details:
        fail(manifest, detail)
    for directory, subdirectories, files in os.walk(folder):
        for name in [*subdirectories, *files]:
            path = Path(directory) / name
            local = LOCAL_DIRECTORIES & set(path.relative_to(folder).parts[:-1])
            if local and path not in tracked:
                continue
            if path.is_symlink():
                if name not in LOCAL_DIRECTORIES or path in tracked:
                    fail(path, "a symbolic link in the provider folder")
            elif path.suffix.lower() == ".pth":
                fail(path, "a .pth file runs code when Python starts")
            elif name.lower() in BUILD_FILES:
                fail(path, f"{name.lower()}: {BUILD_FILES[name.lower()]}")
    return failures


def _tracked(folder: Path) -> set[Path]:
    result = subprocess.run(
        ["git", "-C", str(folder), "ls-files", "-z"],
        capture_output=True,
        text=True,
        check=False,
    )
    return {folder / name for name in result.stdout.split("\0") if name}


def allowed_dependencies(root: Path, provider: str) -> set[str]:
    """Import names that the provider's own allowlist entry adds."""
    path = root / "policy/allowed-dependencies.yaml"
    policy = yaml.safe_load(path.read_text()) if path.is_file() else {}
    names = (policy or {}).get("providers", {}).get(provider, [])
    return {name.lower().replace("-", "_") for name in names}


def check_folder(
    folder: Path, provider: str, dependencies: set[str], shown: Path
) -> tuple[list[str], int]:
    """Check one provider folder; return the failure lines and the number of Python files.

    `shown` is the folder as the failure lines write it.
    """
    package = f"sps_provider_{provider.replace('-', '_')}"
    source = folder / "src"
    failures: set[tuple[str, int, str, str]] = set()

    def relative(path: Path) -> str:
        return (shown / path.relative_to(folder)).as_posix()

    manifest = source / package / "sps-provider.yaml"
    domains: list[str] = []
    try:
        declared = yaml.safe_load(manifest.read_text())["api_domains"]
        domains = [d for d in declared if isinstance(d, str)]
    except (OSError, yaml.YAMLError, KeyError, TypeError):
        failures.add((relative(manifest), 1, "host", "no readable api_domains"))

    adapter = Adapter(package, domains)
    adapter.dependencies = dependencies - {"sandbox_provider_spec"}
    adapter.failures = failures
    tracked = _tracked(folder)
    count = 0
    paths = [source, *sorted(source.rglob("*"))]
    for path in paths:
        if path.is_symlink():
            failures.add((relative(path), 1, "import", "a symbolic link under src"))
            continue
        if not path.is_file():
            continue
        if "__pycache__" in path.parts and path not in tracked:
            continue  # what a local test run leaves behind
        if path.suffix.lower() in BINARY_SUFFIXES:
            failures.add((relative(path), 1, "import", "an importable file that is not source"))
        if path.suffix != ".py":
            continue
        count += 1
        parts = list(path.relative_to(source).with_suffix("").parts)
        if parts[0] != package or len(parts) < 2:
            failures.add((relative(path), 1, "import", f"source outside the package {package}"))
        is_package = parts[-1] == "__init__"
        name = ".".join(parts[:-1] if is_package else parts)
        try:
            tree = ast.parse(path.read_bytes())
        except (SyntaxError, ValueError) as error:
            line = getattr(error, "lineno", None) or 1
            failures.add((relative(path), line, "import", f"cannot be parsed: {error}"))
            continue
        parent = name if is_package else name.rpartition(".")[0]
        adapter.modules[name] = Module(name, parent, relative(path), tree)
    if not count:
        failures.add((relative(source), 1, "import", "no Python source under src"))
    for module in adapter.modules.values():
        adapter.check_module(module)
    failures |= check_build(folder, provider, package, tracked, relative)
    lines = [f"{provider}: {p}:{n}: {rule}: {detail}" for p, n, rule, detail in sorted(failures)]
    return lines, count


def changed_providers(root: Path, base: str) -> list[str]:
    folders = {p.split("/")[1] for p in changed_paths(root, base) if p.startswith("providers/")}
    return sorted(f for f in folders if not f.startswith("_") and (root / "providers" / f).is_dir())


def run(root: Path, provider: str) -> bool:
    """Check `providers/<provider>` and print the outcome; return whether it passed."""
    folder = root / "providers" / provider
    if provider in cloud_owned(root):
        print(f"{provider}: skipped (published from BoxRouter's own source)")
        return True
    if not folder.is_dir():
        print(f"{provider}: no folder providers/{provider}", file=sys.stderr)
        return False
    if (folder / "endpoint.yaml").is_file() and not (folder / "src").exists():
        print(f"{provider}: skipped (an endpoint folder has no code)")
        return True
    dependencies = allowed_dependencies(root, provider)
    return report(folder, provider, dependencies, Path("providers") / provider)


def report(folder: Path, provider: str, dependencies: set[str], shown: Path) -> bool:
    failures, count = check_folder(folder, provider, dependencies, shown)
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return False
    print(f"{provider}: code checks passed ({count} files)")
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("providers", nargs="*", help="provider ids under providers/")
    parser.add_argument("--changed", action="store_true", help="every provider folder HEAD changes")
    parser.add_argument("--base", help="git ref that --changed compares HEAD with")
    parser.add_argument(
        "--path", type=Path, action="append", default=[], help="a provider folder anywhere"
    )
    parser.add_argument("--root", type=Path, default=Path("."), help="repository root")
    args = parser.parse_args(argv)
    if args.changed != bool(args.base):
        parser.error("--changed and --base go together")
    if not (args.providers or args.path or args.changed):
        parser.error("name a provider, or pass --changed or --path")
    providers = list(args.providers)
    if args.changed:
        providers += changed_providers(args.root, args.base)
        if not providers:
            print("code checks: no provider folder changed")
    passed = [run(args.root, provider) for provider in dict.fromkeys(providers)]
    for folder in args.path:
        manifests = sorted(folder.glob("src/sps_provider_*/sps-provider.yaml"))
        if not manifests:
            print(f"{folder}: no src/sps_provider_*/sps-provider.yaml", file=sys.stderr)
            passed.append(False)
            continue
        provider = yaml.safe_load(manifests[0].read_text())["provider_id"]
        dependencies = allowed_dependencies(args.root, provider)
        passed.append(report(folder, provider, dependencies, folder))
    return 0 if all(passed) else 1


if __name__ == "__main__":
    sys.exit(main())
