import asyncio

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


@app.command()
def worker(concurrency: int = typer.Option(4, min=1)) -> None:
    from integration_platform.interfaces.container import Container
    from integration_platform.interfaces.worker import run_worker

    async def main():
        runtime = Container(Settings())
        try:
            await run_worker(runtime, concurrency)
        finally:
            await runtime.close()

    asyncio.run(main())


@app.command()
def scheduler() -> None:
    from integration_platform.interfaces.container import Container
    from integration_platform.interfaces.scheduler import run_scheduler

    async def main():
        runtime = Container(Settings())
        try:
            await run_scheduler(runtime)
        finally:
            await runtime.close()

    asyncio.run(main())
