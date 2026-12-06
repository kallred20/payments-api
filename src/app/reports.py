from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from app.db import get_conn
from app.ecr_auth import require_ecr_jwt

class ReportRoute(APIRoute):
    def get_route_handler(self):
        handle = super().get_route_handler()

        async def reject_invalid_reports(request: Request):
            try:
                return await handle(request)
            except RequestValidationError as exc:
                raise HTTPException(status_code=422, detail="Invalid terminal report") from exc

        return reject_invalid_reports


router = APIRouter(route_class=ReportRoute)
Reference = Annotated[str, StringConstraints(min_length=1, max_length=64)]
TerminalTimestamp = Annotated[str, StringConstraints(pattern=r"^[0-9]{14}$")]


class ReportModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class BatchEntry(ReportModel):
    batch_number: Reference
    settlement_date: TerminalTimestamp


class BatchHistory(ReportModel):
    batches: list[BatchEntry] = Field(max_length=7)


class BatchTotals(ReportModel):
    batch_number: Reference
    timestamp: TerminalTimestamp
    credit_count: int | None = None
    credit_amount: int | None = None
    debit_count: int | None = None
    debit_amount: int | None = None
    ebt_count: int | None = None
    ebt_amount: int | None = None
    gift_count: int | None = None
    gift_amount: int | None = None
    loyalty_count: int | None = None
    loyalty_amount: int | None = None
    cash_count: int | None = None
    cash_amount: int | None = None


class SettlementFailure(ReportModel):
    batch_number: Reference | None = None
    ecr_reference_number: Reference | None = None
    host_reference_number: Reference | None = None
    terminal_reference_number: Reference | None = None
    host_response_code: Reference | None = None
    timestamp: TerminalTimestamp | None = None
    amount: int | None = None


class ReportRequest(ReportModel):
    report_id: UUID
    terminal_id: Reference


class BatchHistoryRequest(ReportRequest):
    report_name: Literal["batch_history"]
    payload: BatchHistory


class BatchTotalsRequest(ReportRequest):
    report_name: Literal["batch_totals"]
    payload: BatchTotals


class SettlementFailureRequest(ReportRequest):
    report_name: Literal["settlement_failure"]
    payload: SettlementFailure


TerminalReportRequest = Annotated[
    BatchHistoryRequest | BatchTotalsRequest | SettlementFailureRequest,
    Field(discriminator="report_name"),
]


class ReportResponse(BaseModel):
    id: int


@router.post("/reports", response_model=ReportResponse, dependencies=[Depends(require_ecr_jwt)])
def save_report(body: TerminalReportRequest):
    with get_conn() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO terminal_reports (report_id, terminal_id, report_name, payload)
                VALUES (%s::uuid, %s, %s, %s::jsonb)
                ON CONFLICT (report_id) DO UPDATE
                    SET report_id = EXCLUDED.report_id
                    WHERE terminal_reports.terminal_id = EXCLUDED.terminal_id
                      AND terminal_reports.report_name = EXCLUDED.report_name
                      AND terminal_reports.payload = EXCLUDED.payload
                RETURNING id
                """,
                (
                    str(body.report_id),
                    body.terminal_id,
                    body.report_name,
                    body.payload.model_dump_json(exclude_none=True),
                ),
            )
            row = cur.fetchone()
            if row is None:
                raise HTTPException(status_code=409, detail="Report ID is already in use")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
    return ReportResponse(id=row[0])
