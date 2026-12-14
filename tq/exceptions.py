class Cancelled(BaseException):
    pass


class SelectionError(RuntimeError):
    pass


class WaitTimeout(TimeoutError):
    pass
