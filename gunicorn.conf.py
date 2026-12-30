"""Bound worker ownership and allow short concurrent readiness requests."""
workers = 1
worker_class = "gthread"
threads = 2
timeout = 60
graceful_timeout = 30
