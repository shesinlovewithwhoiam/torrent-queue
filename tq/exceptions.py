class Reject(Exception):
    def __init__(self, reason: str, delete: bool = True):
        if not isinstance(reason, str) or not reason.strip():
            raise TypeError("Reject needs a non-empty reason string")
        if not isinstance(delete, bool):
            raise TypeError(f"Reject delete needs True or False, got {delete!r}")
        super().__init__(reason)
        self.reason = reason
        self.delete = delete


class Cancelled(BaseException):
    pass

class Timeout(Exception):
    pass