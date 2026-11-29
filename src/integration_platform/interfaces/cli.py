import typer
from alembic import command
from alembic.config import Config

from integration_platform.interfaces.settings import Settings

app = typer.Typer(no_args_is_help=True)


@app.command()
def migrate() -> None:
    config = Config()
    config.set_main_option("script_location", "integration_platform.infrastructure.db:migrations")
    config.attributes["database_url"] = Settings().database_url.get_secret_value()
    command.upgrade(config, "head")
