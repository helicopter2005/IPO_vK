from datetime import UTC, datetime
from functools import partial

import httpx
import structlog

from integration_platform.application.engine import Engine
from integration_platform.application.management import Management
from integration_platform.application.triggers import Triggers
from integration_platform.infrastructure.concurrency import ProcessLimiter
from integration_platform.infrastructure.db.store import Database
from integration_platform.infrastructure.expressions import JmesPathEvaluator
from integration_platform.infrastructure.registry import build_registry
from integration_platform.infrastructure.security import FernetCipher
from integration_platform.interfaces.settings import Settings


class Container:
    def __init__(self, settings: Settings):
        self.settings = settings
        structlog.configure(
            processors=[structlog.processors.TimeStamper(fmt="iso"),
                        structlog.processors.add_log_level, structlog.processors.JSONRenderer()],
            wrapper_class=structlog.make_filtering_bound_logger(settings.log_level.upper()),
        )
        self.clock = partial(datetime.now, UTC)
        self.db = Database(settings.database_url.get_secret_value())
        self.cipher = FernetCipher(settings.fernet_key.get_secret_value())
        self.expressions = JmesPathEvaluator()
        self.http = httpx.AsyncClient(timeout=30, follow_redirects=False, trust_env=False)
        self.registry = build_registry(self.http)
        self.management = Management(self.registry, self.expressions, self.cipher, self.clock)
        self.engine = Engine(self.db.transaction, self.registry, self.expressions, self.cipher,
                             self.clock, ProcessLimiter(), self.db.entity_lock)
        self.triggers = Triggers(self.engine)
        self.log = structlog.get_logger()

    async def close(self):
        await self.http.aclose()
        await self.db.close()
