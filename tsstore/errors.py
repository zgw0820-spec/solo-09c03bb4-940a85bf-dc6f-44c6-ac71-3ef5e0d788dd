"""统一错误类型，携带 HTTP 状态码与机器可读 details。"""


class StoreError(Exception):
    status = 400
    code = "store_error"

    def __init__(self, message: str, *, details=None, status: int | None = None,
                 code: str | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}
        if status is not None:
            self.status = status
        if code is not None:
            self.code = code

    def to_dict(self) -> dict:
        d = {"error": self.code, "message": self.message}
        if self.details:
            d["details"] = self.details
        return d


class BadRequest(StoreError):
    status = 400
    code = "bad_request"


class ConflictError(StoreError):
    """同序列同毫秒与当前可见值异值：整批拒收，不升序号。"""

    status = 409
    code = "value_conflict"


class NotFound(StoreError):
    status = 404
    code = "not_found"


class ConflictState(StoreError):
    status = 409
    code = "state_conflict"
