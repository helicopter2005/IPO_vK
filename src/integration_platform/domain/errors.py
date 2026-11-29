class PlatformError(Exception):
    code = "invalid_request"
    status = 400

    def __init__(self, message: str, details: object = None) -> None:
        super().__init__(message)
        self.details = details


class NotFound(PlatformError):
    code = "not_found"
    status = 404


class Conflict(PlatformError):
    code = "conflict"
    status = 409


class InvalidFlow(PlatformError):
    code = "invalid_flow"
    status = 422


class Unauthorized(PlatformError):
    code = "unauthorized"
    status = 401


class PermanentError(Exception):
    pass


class RetryableError(Exception):
    def __init__(self, message: str, retry_after: float = 0) -> None:
        super().__init__(message)
        self.retry_after = retry_after
