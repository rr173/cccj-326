"""FastAPI 应用：多产品生产值班的响应协调。

只做本地协调：不联网探测、不发送外部消息。所有状态存于 SQLite。
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal, Optional

from fastapi import APIRouter, FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .db import Database
from .schemas import (
    AlertConfigIn,
    AlertConfigOut,
    AlertConfigState,
    AreaDetail,
    AreaReturnIn,
    AreaReturnOut,
    CheckView,
    ClaimIn,
    ClaimOut,
    ConfirmIn,
    ConfirmOut,
    CutoverCalendarOut,
    CutoverStatusOut,
    DependencyBatchIn,
    DependencyBatchOut,
    DependencyListOut,
    ErrorResponse,
    EventView,
    FindingIn,
    FindingOut,
    ImpactPeriodView,
    IncidentView,
    ProductImpactsOut,
    QueueView,
    RedundancyGroupIn,
    RedundancyGroupView,
    SignalIn,
    SignalOut,
    TeamsView,
    TicketCancelIn,
    TicketCreateIn,
    TicketDetail,
    TicketRescheduleIn,
    TicketStartIn,
    TicketStartOut,
    TicketView,
)
from .service import Coordinator, CutoverCoordinator, DependencyCoordinator, DomainError

DB_PATH = os.environ.get("COORDINATOR_DB", str(Path(__file__).resolve().parent.parent / "data" / "coordinator.db"))

# 影响时段查询的状态过滤：active=仍在影响中，ended=已结束，all=全部。
ImpactStatus = Literal["active", "ended", "all"]


def create_app(db_path: Optional[str] = None) -> FastAPI:
    # Database 在首次读写时才真正建库，避免仅 import 就产生文件副作用。
    database = Database(db_path or DB_PATH)
    coordinator = Coordinator(database)
    cutover = CutoverCoordinator(database)
    dependencies = DependencyCoordinator(database)

    app = FastAPI(
        title="生产值班 - 故障响应协调器",
        version="1.2.0",
        description=(
            "同一产品的告警信号（按 seq 单调递增）、区域责任团队、值班领用、"
            "恢复待确认与故障结案；计划割接的预约、开工放行与逐区归还；"
            "跨产品服务依赖维护与故障影响时段查询。"
            "纯本地协调，不探测、不外发消息，也不实际执行割接。"
        ),
    )
    app.state.coordinator = coordinator
    app.state.cutover = cutover
    app.state.dependencies = dependencies
    app.state.database = database

    @app.exception_handler(DomainError)
    async def _domain_error(_: Request, exc: DomainError) -> JSONResponse:
        body: dict = {"error": {"code": exc.code, "message": exc.message}}
        if exc.detail is not None:
            # 预约/开工被拒时附带冲突区域与不达标冗余组，便于值班定位。
            body["error"]["detail"] = exc.detail
        return JSONResponse(status_code=exc.status_code, content=body)

    @app.exception_handler(Exception)
    async def _unexpected(_: Request, exc: Exception) -> JSONResponse:
        # 业务异常之外的数据库/逻辑错误给稳定错误体，便于值班定位。
        return JSONResponse(
            status_code=500,
            content={"error": {"code": "internal_error", "message": str(exc)}},
        )

    router = APIRouter(prefix="/api/v1/products/{product_id}")

    # ------------------------------------------------------------ alert config
    @router.put(
        "/alerts/{alert_id}",
        response_model=AlertConfigOut,
        responses={404: {"model": ErrorResponse}},
        summary="配置/更新告警的责任团队与影响区域",
    )
    def put_alert(product_id: str, alert_id: str, body: AlertConfigIn) -> dict:
        return coordinator.put_config(product_id, alert_id, body.model_dump())

    @router.delete(
        "/alerts/{alert_id}",
        status_code=204,
        responses={404: {"model": ErrorResponse}},
        summary="删除告警配置（同时清除其信号状态）",
    )
    def delete_alert(product_id: str, alert_id: str) -> None:
        coordinator.delete_config(product_id, alert_id)

    @router.get(
        "/alerts",
        response_model=list[AlertConfigState],
        summary="查询全部告警配置及当前信号状态",
    )
    def list_alerts(product_id: str) -> list[dict]:
        return coordinator.list_configs(product_id)

    # ---------------------------------------------------------------- signals
    @router.post(
        "/alerts/{alert_id}/signals",
        response_model=SignalOut,
        responses={404: {"model": ErrorResponse}},
        summary="上报信号开/关；迟到旧 seq 被忽略",
    )
    def post_signal(product_id: str, alert_id: str, body: SignalIn) -> dict:
        return coordinator.signal(product_id, alert_id, body.seq, body.state)

    # ------------------------------------------------------------ area actions
    @router.post(
        "/areas/{area_id}/claim",
        response_model=ClaimOut,
        responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="当前有权团队领用区域（同一轮只能一队领）",
    )
    def claim_area(product_id: str, area_id: str, body: ClaimIn) -> dict:
        return coordinator.claim(product_id, area_id, body.team_id, body.operator)

    @router.post(
        "/areas/{area_id}/findings",
        response_model=FindingOut,
        responses={403: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="登记排查事实（受理团队变化后旧事实保留）",
    )
    def add_finding(product_id: str, area_id: str, body: FindingIn) -> dict:
        return coordinator.add_finding(
            product_id, area_id, body.text, body.team_id, body.operator
        )

    @router.post(
        "/areas/{area_id}/confirm",
        response_model=ConfirmOut,
        responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="最后一位受理者确认结案（活动覆盖时禁止）",
    )
    def confirm_area(product_id: str, area_id: str, body: ConfirmIn) -> dict:
        return coordinator.confirm(
            product_id,
            area_id,
            body.team_id,
            body.operator,
            body.receipt,
            body.round_no,
        )

    @router.get(
        "/areas/{area_id}",
        response_model=AreaDetail,
        responses={404: {"model": ErrorResponse}},
        summary="区域交接状态、历史轮次、排查事实与领用记录",
    )
    def area_detail(product_id: str, area_id: str) -> dict:
        return coordinator.area_detail(product_id, area_id)

    # ------------------------------------------------------------------ views
    @router.get(
        "/incident",
        response_model=IncidentView,
        summary="故障视图：是否结束、各区域状态、待确认与队列",
    )
    def incident(product_id: str) -> dict:
        return coordinator.incident_view(product_id)

    @router.get(
        "/queue",
        response_model=QueueView,
        summary="值班队列：可领区域、已恢复待确认、需接手",
    )
    def queue(product_id: str) -> dict:
        return coordinator.queue_view(product_id)

    @router.get(
        "/teams",
        response_model=TeamsView,
        summary="各区域当前责任/可领团队与按团队派单",
    )
    def teams(product_id: str) -> dict:
        return coordinator.teams_view(product_id)

    @router.get(
        "/events",
        response_model=list[EventView],
        summary="产品内操作流水（一致先后顺序）",
    )
    def events(product_id: str, limit: int = Query(default=100, ge=1, le=1000)) -> list[dict]:
        return coordinator.events(product_id, limit)

    @router.get(
        "/check",
        response_model=CheckView,
        summary="只读一致性检查",
    )
    def check(product_id: str) -> dict:
        return coordinator.check(product_id, app.version)

    # ------------------------------------------------------------ 计划割接
    @router.put(
        "/redundancy-groups/{group_id}",
        response_model=RedundancyGroupView,
        responses={400: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="新增/修改冗余组（成员区域 + 至少保留可用数）",
    )
    def put_group(product_id: str, group_id: str, body: RedundancyGroupIn) -> dict:
        return cutover.put_group(product_id, group_id, body.model_dump())

    @router.delete(
        "/redundancy-groups/{group_id}",
        status_code=204,
        responses={404: {"model": ErrorResponse}},
        summary="删除冗余组（不涉及任何实际占用）",
    )
    def delete_group(product_id: str, group_id: str) -> None:
        cutover.delete_group(product_id, group_id)

    @router.get(
        "/redundancy-groups",
        response_model=list[RedundancyGroupView],
        summary="冗余组列表及各组当前可用数与是否低于下限",
    )
    def list_groups(product_id: str) -> list[dict]:
        return cutover.list_groups(product_id)

    @router.post(
        "/cutovers",
        response_model=TicketView,
        responses={400: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="预约割接（整单接受或拒绝）",
    )
    def create_ticket(product_id: str, body: TicketCreateIn) -> dict:
        return cutover.create_ticket(
            product_id,
            body.model_dump(),
            body.created_by if "created_by" in body.model_fields_set else None,
        )

    @router.get(
        "/cutovers",
        response_model=list[TicketView],
        summary="预约单列表（可按状态过滤）",
    )
    def list_tickets(product_id: str, status: Optional[str] = Query(default=None)) -> list[dict]:
        return cutover.list_tickets(product_id, status=status)

    @router.get(
        "/cutovers/calendar",
        response_model=CutoverCalendarOut,
        summary="割接日历：仍占窗口的预约（已开工提前归还也保留原窗口）",
    )
    def cutover_calendar(
        product_id: str,
        start: Optional[str] = Query(default=None),
        end: Optional[str] = Query(default=None),
    ) -> dict:
        return cutover.calendar_view(product_id, start, end)

    @router.get(
        "/cutovers/status",
        response_model=CutoverStatusOut,
        summary="割接总览：各单状态与各冗余组是否低于下限",
    )
    def cutover_status(product_id: str) -> dict:
        return cutover.status_view(product_id)

    @router.get(
        "/cutovers/{ticket_no}",
        response_model=TicketDetail,
        responses={404: {"model": ErrorResponse}},
        summary="预约版本、开工与逐区归还状态",
    )
    def ticket_detail(product_id: str, ticket_no: str) -> dict:
        return cutover.ticket_detail(product_id, ticket_no)

    @router.post(
        "/cutovers/{ticket_no}/reschedule",
        response_model=TicketView,
        responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="改期（仅未开工单；失败保留原预约）",
    )
    def reschedule_ticket(product_id: str, ticket_no: str, body: TicketRescheduleIn) -> dict:
        return cutover.reschedule_ticket(
            product_id, ticket_no, body.model_dump(), body.operator
        )

    @router.post(
        "/cutovers/{ticket_no}/cancel",
        response_model=TicketView,
        responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="撤销（仅未开工单）",
    )
    def cancel_ticket(product_id: str, ticket_no: str, body: TicketCancelIn) -> dict:
        return cutover.cancel_ticket(
            product_id, ticket_no, body.reason, body.operator
        )

    @router.post(
        "/cutovers/{ticket_no}/start",
        response_model=TicketStartOut,
        responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="现场凭当前预约版本申请开工（全部校验通过才发放凭据并占用整单区域）",
    )
    def start_ticket(product_id: str, ticket_no: str, body: TicketStartIn) -> dict:
        return cutover.start_ticket(product_id, ticket_no, body.model_dump())

    @router.post(
        "/cutovers/{ticket_no}/areas/{area_id}/return",
        response_model=AreaReturnOut,
        responses={403: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="凭开工凭据逐区归还（目标区无活动告警才可归还）",
    )
    def return_area(
        product_id: str, ticket_no: str, area_id: str, body: AreaReturnIn
    ) -> dict:
        return cutover.return_area(product_id, ticket_no, area_id, body.model_dump())

    # ---------------------------------------------------------- 故障影响（产品维度）
    @router.get(
        "/impacts",
        response_model=ProductImpactsOut,
        summary="本产品作为受影响方的影响时段（标明根故障产品与故障 ID）",
    )
    def product_impacts(
        product_id: str, status: ImpactStatus = Query(default="all")
    ) -> dict:
        return dependencies.impacts_for_product(product_id, status)

    @router.get(
        "/impacts/caused",
        response_model=ProductImpactsOut,
        summary="本产品活动/历史故障沿依赖关系影响了哪些其他产品",
    )
    def product_impacts_caused(
        product_id: str, status: ImpactStatus = Query(default="all")
    ) -> dict:
        return dependencies.impacts_caused(product_id, status)

    app.include_router(router)

    # ---------------------------------------------------- 服务依赖（跨产品）
    deps_router = APIRouter(prefix="/api/v1")

    @deps_router.get(
        "/dependencies",
        response_model=DependencyListOut,
        summary="依赖边列表（可按相关产品过滤）",
    )
    def list_dependencies(product_id: Optional[str] = Query(default=None)) -> dict:
        return dependencies.list_edges(product_id)

    @deps_router.post(
        "/dependencies",
        response_model=DependencyBatchOut,
        responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
        summary="整批应用依赖变更（全部生效或全部不生效；拒绝成环）",
    )
    def apply_dependencies(body: DependencyBatchIn) -> dict:
        return dependencies.apply_batch(body.model_dump())

    @deps_router.get(
        "/impacts",
        response_model=list[ImpactPeriodView],
        summary="全局影响时段查询（可按产品/根故障过滤）",
    )
    def list_impacts(
        status: ImpactStatus = Query(default="all"),
        product_id: Optional[str] = Query(default=None),
        root_product_id: Optional[str] = Query(default=None),
        incident_id: Optional[int] = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> list[dict]:
        return dependencies.list_impacts(
            status=status,
            product_id=product_id,
            root_product_id=root_product_id,
            incident_id=incident_id,
            limit=limit,
        )

    app.include_router(deps_router)

    @app.get("/healthz", summary="健康检查")
    def healthz() -> dict:
        return {"status": "ok"}

    return app


app = create_app()
