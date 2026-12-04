"""领域服务注册表：通用资源路由按模块 key 分派到独立业务服务。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.endpoint import EndpointService
from app.services.lease import LeaseService
from app.services.callback import CallbackService
from app.services.timeout import TimeoutService
from app.services.queue import QueueService
from app.services.retry import RetryService
from app.services.throttle import ThrottleService
from app.services.worker import WorkerService
from app.services.routing import RoutingService
from app.services.audit import AuditService
from app.services.blacklist import BlacklistService
from app.services.quota import QuotaService
from app.services.schedule import ScheduleService
from app.services.dependency import DependencyService
from app.services.drain import DrainService
from app.services.alert import AlertService
from app.services.checkpoint import CheckpointService
from app.services.deadletter import DeadletterService
from app.services.namespace import NamespaceService
from app.services.circuit import CircuitService
from app.services.handover import HandoverService, InstructionService

SERVICES: dict[str, BaseModuleService] = {
    "endpoint": EndpointService(),
    "lease": LeaseService(),
    "callback": CallbackService(),
    "timeout": TimeoutService(),
    "queue": QueueService(),
    "retry": RetryService(),
    "throttle": ThrottleService(),
    "worker": WorkerService(),
    "routing": RoutingService(),
    "audit": AuditService(),
    "blacklist": BlacklistService(),
    "quota": QuotaService(),
    "schedule": ScheduleService(),
    "dependency": DependencyService(),
    "drain": DrainService(),
    "alert": AlertService(),
    "checkpoint": CheckpointService(),
    "deadletter": DeadletterService(),
    "namespace": NamespaceService(),
    "circuit": CircuitService(),
    "handover": HandoverService(),
    "instruction": InstructionService(),
}


def service_for(module: str) -> BaseModuleService | None:
    return SERVICES.get(module)
