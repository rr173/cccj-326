from typing import Literal, Optional

from pydantic import BaseModel, Field


# ---------------------------------------------------------------- configuration
class AlertConfigIn(BaseModel):
    """一条告警的配置：责任团队 + 影响区域。"""
    team_id: str = Field(min_length=1)
    team_name: Optional[str] = None
    area_id: str = Field(min_length=1)
    area_name: Optional[str] = None


class AlertConfigOut(BaseModel):
    product_id: str
    alert_id: str
    team_id: str
    team_name: Optional[str]
    area_id: str
    area_name: Optional[str]
    updated_at: str


class AlertConfigState(BaseModel):
    product_id: str
    alert_id: str
    team_id: str
    team_name: Optional[str]
    area_id: str
    area_name: Optional[str]
    updated_at: str
    seq: Optional[int] = None
    signal_state: Optional[Literal["on", "off"]] = "off"
    signal_updated_at: Optional[str] = None


# -------------------------------------------------------------------- signals
class SignalIn(BaseModel):
    """监控器上报：seq 在该信号的监听器内单调递增，只前进不后退。"""
    seq: int = Field(ge=0)
    state: Literal["on", "off"]


class SignalOut(BaseModel):
    product_id: str
    alert_id: str
    seq: int
    state: Literal["on", "off"]
    applied: bool
    accepted: bool
    note: str
    current_seq: int
    current_state: Literal["on", "off"]
    incident_id: Optional[int] = None
    incident_status: Optional[Literal["open", "ended"]] = None


# -------------------------------------------------------------- area / claims
class ClaimIn(BaseModel):
    team_id: str = Field(min_length=1)
    operator: Optional[str] = None


class ClaimOut(BaseModel):
    claim_id: int
    area_id: str
    round_no: int
    team_id: str
    operator: Optional[str]
    claimed_at: str
    takeover: bool
    previous_accepter: Optional[str]


class FindingIn(BaseModel):
    text: str = Field(min_length=1)
    team_id: Optional[str] = None
    operator: Optional[str] = None


class FindingOut(BaseModel):
    finding_id: int
    area_id: str
    round_no: int
    claim_id: Optional[int]
    team_id: str
    operator: Optional[str]
    text: str
    created_at: str


class ClaimRecord(BaseModel):
    claim_id: int
    round_no: int
    team_id: str
    operator: Optional[str]
    status: Literal["active", "revoked", "confirmed"]
    claimed_at: str
    ended_at: Optional[str]
    revoked_reason: Optional[str]
    previous_team: Optional[str]


class ConfirmIn(BaseModel):
    team_id: str = Field(min_length=1)
    operator: Optional[str] = None
    # 结案回执 / 轮次用来防止旧回执关闭新一轮。两者可选；
    # 一旦提供就必须与当前待确认轮次一致。
    receipt: Optional[str] = None
    round_no: Optional[int] = Field(default=None, ge=1)


# --------------------------------------------------------------------- views
DutyStatus = Literal[
    "unclaimed",
    "claimed",
    "takeover_required",
    "awaiting_confirmation",
    "confirmed",
    "auto_ended",
]
RoundStatus = Literal["active", "awaiting_confirmation", "confirmed", "auto_ended"]


class AreaView(BaseModel):
    product_id: str
    incident_id: int
    area_id: str
    area_name: Optional[str]
    round_id: int
    round_no: int
    round_created_at: str
    status: RoundStatus
    duty_status: DutyStatus
    has_active_coverage: bool
    alert_ids: list[str]
    active_alert_ids: list[str]
    eligible_teams: list[str]
    claimant: Optional[str]
    claim_id: Optional[int]
    claim_status: Optional[str]
    last_accepter: Optional[str]
    last_accepter_claim_id: Optional[int]
    previous_accepter: Optional[str]
    handover_required: bool
    claimable: bool
    awaiting_confirmation: bool
    recovered_awaiting_confirmation: bool
    receipt: Optional[str]
    claim_count: int
    findings_count: int
    confirmed_at: Optional[str] = None
    auto_ended_at: Optional[str] = None


class RoundView(BaseModel):
    round_id: int
    incident_id: int
    area_id: str
    area_name: Optional[str]
    round_no: int
    status: RoundStatus
    duty_status: DutyStatus
    receipt: Optional[str]
    last_accepter: Optional[str]
    claim_count: int
    findings_count: int
    created_at: str
    updated_at: str
    confirmed_at: Optional[str]
    auto_ended_at: Optional[str]
    is_current: bool


class AreaDetail(AreaView):
    history: list[RoundView]
    findings: list[FindingOut]
    claims: list[ClaimRecord]


class IncidentView(BaseModel):
    product_id: str
    status: Literal["none", "open", "ended"]
    incident_id: Optional[int]
    opened_at: Optional[str]
    ended_at: Optional[str]
    ended: bool
    active_signal_count: int
    all_signals_off: bool
    areas: list[AreaView]
    queue: list[AreaView]
    pending_confirmation: list[AreaView]
    auto_ended_areas: list[str]
    confirmed_areas: list[str]
    incident_count: int


class QueueView(BaseModel):
    product_id: str
    incident_id: Optional[int]
    incident_status: Literal["none", "open", "ended"]
    ended: bool
    queue: list[AreaView]
    pending_confirmation: list[AreaView]
    handover_required: list[AreaView]


class TeamsView(BaseModel):
    product_id: str
    incident_id: Optional[int]
    incident_status: Literal["none", "open", "ended"]
    teams_by_area: dict[str, list[str]]
    claimable_by_area: dict[str, list[str]]
    claimed_by_area: dict[str, str]
    queue_by_team: dict[str, list[str]]
    all_claimable_teams: list[str]


class ConfirmOut(BaseModel):
    product_id: str
    area: AreaView
    receipt: str
    incident_status: Literal["open", "ended"]
    incident_ended: bool


class EventView(BaseModel):
    event_id: int
    product_id: str
    incident_id: Optional[int]
    area_id: Optional[str]
    round_id: Optional[int]
    kind: str
    team_id: Optional[str]
    detail: Optional[str]
    created_at: str


class CheckView(BaseModel):
    product_id: str
    version: str
    incident_status: Literal["none", "open", "ended"]
    problems: list[str]


class ErrorBody(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorBody


# -------------------------------------------------------------- 计划割接
class RedundancyGroupIn(BaseModel):
    """冗余组：成员区域 + 至少保留的可用区域数。areas 省略表示不改成员。"""
    name: Optional[str] = None
    min_available: int = Field(ge=0)
    areas: Optional[list[str]] = None


class RedundancyGroupView(BaseModel):
    product_id: str
    group_id: str
    name: Optional[str]
    min_available: int
    areas: list[str]
    occupied_areas: list[str]
    active_alert_areas: list[str]
    # 仅扣除未归还占用（规则变更口径）。
    usable_now: int
    # 扣除未归还占用与活动告警（查询口径）。
    available_now: int
    below_minimum: bool
    shortfall: int
    created_at: str
    updated_at: str


class TicketCreateIn(BaseModel):
    ticket_no: str = Field(min_length=1)
    title: Optional[str] = None
    areas: list[str] = Field(min_length=1)
    area_names: Optional[dict[str, str]] = None
    window_start: str
    window_end: str
    created_by: Optional[str] = None


class TicketRescheduleIn(BaseModel):
    window_start: str
    window_end: str
    operator: Optional[str] = None


class TicketCancelIn(BaseModel):
    reason: Optional[str] = None
    operator: Optional[str] = None


class TicketStartIn(BaseModel):
    version: int = Field(ge=1)
    operator: Optional[str] = None
    areas: Optional[list[str]] = None


class AreaReturnIn(BaseModel):
    credential: str = Field(min_length=1)
    operator: Optional[str] = None


class TicketAreaView(BaseModel):
    area_id: str
    area_name: Optional[str]
    occupied: bool
    returned: bool
    returned_at: Optional[str]
    returned_by: Optional[str]


class TicketView(BaseModel):
    product_id: str
    ticket_no: str
    title: Optional[str]
    status: Literal["scheduled", "started", "cancelled"]
    version: int
    window_start: str
    window_end: str
    created_at: str
    updated_at: str
    created_by: Optional[str]
    started_at: Optional[str]
    start_version: Optional[int]
    credential: Optional[str]
    started_by: Optional[str]
    cancelled_at: Optional[str]
    cancel_reason: Optional[str]
    areas: list[TicketAreaView]
    area_ids: list[str]
    occupied_areas: list[str]
    returned_areas: list[str]
    all_returned: bool


class TicketStartOut(BaseModel):
    ticket_no: str
    ticket_status: Literal["scheduled", "started", "cancelled"]
    version: int
    start_version: Optional[int]
    started_at: Optional[str]
    credential: Optional[str]
    areas: list[str]
    replayed: bool
    ticket: TicketView


class AreaReturnOut(BaseModel):
    ticket_no: str
    ticket_status: Literal["scheduled", "started", "cancelled"]
    area: TicketAreaView
    replayed: bool
    all_returned: bool
    ticket: TicketView


class CutoverCalendarOut(BaseModel):
    product_id: str
    window_start: Optional[str]
    window_end: Optional[str]
    entries: list[TicketView]


class CutoverStatusOut(BaseModel):
    product_id: str
    groups: list[RedundancyGroupView]
    groups_below_minimum: list[RedundancyGroupView]
    tickets: list[TicketView]
    started_tickets: list[TicketView]
    open_occupancies: list[dict]


class CutoverEventView(BaseModel):
    event_id: int
    kind: str
    area_id: Optional[str]
    detail: Optional[str]
    created_at: str


class TicketDetail(TicketView):
    events: list[CutoverEventView]


# -------------------------------------------------------------- 服务依赖与故障影响
class DependencyEdgeIn(BaseModel):
    """一条依赖边：dependent 依赖 dependency（dependency 故障可能影响 dependent）。"""
    dependent: str = Field(min_length=1)
    dependency: str = Field(min_length=1)


class DependencyBatchIn(BaseModel):
    """整批依赖变更：全部生效或全部不生效；同一批内先删后加。"""
    add: list[DependencyEdgeIn] = []
    remove: list[DependencyEdgeIn] = []


class DependencyEdgeView(BaseModel):
    dependent: str
    dependency: str
    created_at: str


class DependencyListOut(BaseModel):
    edges: list[DependencyEdgeView]
    products: list[str]


class DependencyBatchOut(BaseModel):
    applied: bool
    added: list[DependencyEdgeIn]
    removed: list[DependencyEdgeIn]
    impacts_started: int
    impacts_ended: int
    edges: list[DependencyEdgeView]


class ImpactPeriodView(BaseModel):
    """影响时段 [started_at, ended_at)；ended_at 为空表示仍在影响中。"""
    impact_id: int
    product_id: str
    root_product_id: str
    incident_id: int
    started_at: str
    ended_at: Optional[str]
    active: bool
    start_reason: Literal["incident_opened", "topology_changed"]
    end_reason: Optional[Literal["incident_ended", "topology_changed"]]


class ProductImpactsOut(BaseModel):
    product_id: str
    impacts: list[ImpactPeriodView]
    active_impacts: Optional[list[ImpactPeriodView]] = None
    affected_products: Optional[list[str]] = None
