import base64
import os
import secrets
from pathlib import Path


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    password = secrets.token_urlsafe(32)
    values = {
        "POSTGRES_PASSWORD": password,
        "DATABASE_URL": f"postgresql+asyncpg://integration:{password}@postgres:5432/integration",
        "FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "API_KEY": secrets.token_urlsafe(32),
    }
    template = (root / ".env.example").read_text(encoding="utf-8")
    lines = []
    for line in template.splitlines():
        key, _, _ = line.partition("=")
        lines.append(f"{key}={values[key]}" if key in values else line)
    try:
        descriptor = os.open(root / ".env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise SystemExit(".env already exists") from None
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
