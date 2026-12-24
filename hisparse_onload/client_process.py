"""Invalidate inherited URMA grants before a Python child can submit or retire them."""
import os

epoch = object()


def _child():
    global epoch
    epoch = object()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_child)
