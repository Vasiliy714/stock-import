from celery import Celery
from kombu import Queue

from stock_import.settings import get_settings

settings = get_settings()

celery_app = Celery("stock_import")
celery_app.conf.update(
    broker_url=settings.rabbitmq_url,
    result_backend=None,
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_reject_on_worker_lost=True,
    task_default_queue=settings.celery_queue,
    task_queues=[Queue(settings.celery_queue)],
    imports=("stock_import.workers.tasks",),
    beat_schedule={
        "dispatch-outbox": {
            "task": "stock_import.dispatch_outbox",
            "schedule": 2.0,
        },
        "expire-uploads": {
            "task": "stock_import.expire_uploads",
            "schedule": 60.0,
        },
        "recover-stale-reports": {
            "task": "stock_import.recover_stale_reports",
            "schedule": 30.0,
        },
        "requeue-stuck-pending": {
            "task": "stock_import.requeue_stuck_pending",
            "schedule": 30.0,
        },
    },
)
