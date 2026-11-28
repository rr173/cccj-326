"""FastAPI 应用：多产品生产值班的响应协调。

只做本地协调：不联网探测、不发送外部消息。所有状态存于 SQLite。
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .db import Database
from .schemas import (
    AlertConfigIn,
    AlertConfigOut,
    AlertConfigState,
    AreaDetail,
    CheckView,
    ClaimIn,
    ClaimOut,
    ConfirmIn,
    ConfirmOut,
    ErrorResponse,
    EventView,
    FindingIn,
    FindingOut,
    IncidentView,
    QueueView,
    SignalIn,
    SignalOut,
    TeamsView,
)
from .service import Coordinator, DomainError

DB_PATH = os.environ.get("COORDINATOR_DB", str(Path(__file__).resolve().parent.parent / "data" / "coordinator.db"))


def create_app(db_path: Optional[str] = None) -> FastAPI:
    # Database 在首次读写时才真正建库，避免仅 import 就产生文件副作用。
    database = Database(db_path or DB_PATH)
    coordinator = Coordinator(database)

    app = FastAPI(
        title="生产值班 - 故障响应协调器",
        version="1.0.0",
        description=(
            "同一产品的告警信号（按 seq 单调递增）、区域责任团队、值班领用、"
            "恢复待确认与故障结案。纯本地协调，不探测、不外发消息。"
        ),
    )
    app.state.coordinator = coordinator
    app.state.database = database

    @app.exception_handler(DomainError)
    async def _domain_error(_: Request, exc: DomainError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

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

    app.include_router(router)

    @app.get("/healthz", summary="健康检查")
    def healthz() -> dict:
        return {"status": "ok"}

    return app


app = create_app()
