import typer
from alembic import command
from alembic.config import Config

from integration_platform.interfaces.settings import Settings

app = typer.Typer(no_args_is_help=True)


@app.command()
def api(host: str = "0.0.0.0", port: int = 8000) -> None:
    import uvicorn

    uvicorn.run("integration_platform.interfaces.api:create_app", factory=True,
                host=host, port=port, access_log=False)


@app.command()
def migrate() -> None:
    config = Config()
    config.set_main_option("script_location", "integration_platform.infrastructure.db:migrations")
    config.attributes["database_url"] = Settings().database_url.get_secret_value()
    command.upgrade(config, "head")
