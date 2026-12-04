"""Gunicorn config.

One worker with multiple threads: quota state is in-process (guarded by a
lock), and report jobs run as background threads. Threads share the WAL
database through per-thread read connections + one guarded writer connection.
"""
import os

bind = f"0.0.0.0:{os.environ.get('PORT', '8000')}"
workers = 1
threads = int(os.environ.get("GUNICORN_THREADS", "8"))
worker_class = "gthread"
timeout = 120
graceful_timeout = 30
keepalive = 5
accesslog = "-"
errorlog = "-"
loglevel = os.environ.get("GUNICORN_LOG_LEVEL", "info")
