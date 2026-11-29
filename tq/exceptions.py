class Reject(BaseException):
    def __init__(self, reason: str, keep_files: bool = False):
        if not isinstance(reason, str) or not reason.strip():
            raise TypeError("Reject needs a non-empty reason string")
        if not isinstance(keep_files, bool):
            raise TypeError(f"Reject keep_files needs True or False, got {keep_files!r}")
        super().__init__(reason)
        self.reason = reason
        self.keep_files = keep_files


class Cancelled(BaseException):
    pass

