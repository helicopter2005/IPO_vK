import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src" / "integration_platform"


def test_layer_dependencies():
    allowed = {
        "domain": {"domain"},
        "application": {"domain", "application"},
        "infrastructure": {"domain", "application", "infrastructure"},
    }
    for layer, dependencies in allowed.items():
        for path in (SRC / layer).rglob("*.py"):
            for item in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(item, ast.ImportFrom):
                    imports = [item.module or ""]
                elif isinstance(item, ast.Import):
                    imports = [alias.name for alias in item.names]
                else:
                    continue
                for name in imports:
                    parts = name.split(".")
                    if parts[0] == "integration_platform" and len(parts) > 1:
                        assert parts[1] in dependencies, path
                    if layer in {"domain", "application"}:
                        assert parts[0] not in {"fastapi", "sqlalchemy", "httpx", "asyncpg"}, path
