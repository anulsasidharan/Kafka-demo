"""Compatibility shims for kafka-python-ng on Windows with Python 3.13+."""

import sys


def apply() -> None:
    """Avoid selector unregister crashes when a socket is already closed."""
    if sys.platform != "win32":
        return

    import selectors

    cls = selectors.SelectSelector
    if getattr(cls, "_kafka_patched_unregister", False):
        return

    original_unregister = cls.unregister

    def unregister(self, fileobj):  # type: ignore[no-untyped-def]
        try:
            return original_unregister(self, fileobj)
        except ValueError:
            try:
                fd = fileobj.fileno() if hasattr(fileobj, "fileno") else fileobj
            except (OSError, ValueError):
                fd = None
            if fd is not None and fd < 0:
                return selectors.SelectorKey(fileobj, fd, 0, None)
            raise

    cls.unregister = unregister  # type: ignore[method-assign]
    cls._kafka_patched_unregister = True
