"""Typed refusal classifier shared by flow.google.com submit and status paths."""

from __future__ import annotations

import structlog

from gflow_cli.api.transports.batchexecute import (
    RpcError,
    find_record,
    parse_frames,
    rpc_errors,
)
from gflow_cli.errors import (
    CONTENT_SAFETY_REASONS,
    MODEL_ACCESS_DENIED_REASON,
    ContentPolicyError,
    ModelAccessDeniedError,
    ModelQuotaReachedError,
    WafRejectionError,
    content_safety_remediation,
    model_quota_reason,
)

log = structlog.get_logger(__name__)

#: Flow's ErrorInfo reason when the bot score rejects a submit as unusual activity.
UNUSUAL_ACTIVITY_REASON = "PUBLIC_ERROR_UNUSUAL_ACTIVITY"

#: Image RPCs where ``PUBLIC_ERROR_MODEL_ACCESS_DENIED`` means the account may not use the model.
_IMAGE_RPCS = ("ogiZ0b", "Z9cAtf", "iFxMud")


def _match_content_safety_reason(reasons: tuple[str, ...]) -> str | None:
    """Match exact or suffixed content-safety reason strings from Flow error envelopes."""
    for reason in reasons:
        if reason in CONTENT_SAFETY_REASONS:
            return reason
    for reason in reasons:
        for token in sorted(CONTENT_SAFETY_REASONS):
            if token in reason:
                return token
    return None


def has_generation_record(text: str, rpcid: str) -> bool:
    """True when ``text`` carries a generation record for ``rpcid``."""
    for frame_rpcid, payload in parse_frames(text):
        if payload is None or frame_rpcid != rpcid:
            continue
        if find_record(payload) is not None:
            return True
    return False


def model_access_refusal(errors: list[RpcError]) -> ModelAccessDeniedError | None:
    """The typed refusal for an image model this account may not use (#2055), or ``None``.

    Image generation only: upscale routes read the same reason as "not offered" (exit 22).
    """
    for err in errors:
        if err.rpcid in _IMAGE_RPCS and MODEL_ACCESS_DENIED_REASON in err.reasons:
            return ModelAccessDeniedError(
                detail=f"Flow refused the submit: {MODEL_ACCESS_DENIED_REASON} (gRPC {err.code})",
                route=f"batchexecute:{err.rpcid}",
            )
    return None


def _submit_refusal(  # pyright: ignore[reportUnusedFunction] - imported by submit paths
    text: str,
    rpcids: tuple[str, ...],
    *,
    generation_record_exempts: bool = True,
) -> (
    WafRejectionError | ContentPolicyError | ModelQuotaReachedError | ModelAccessDeniedError | None
):
    """The typed refusal a submit reply states on the wire, or ``None``.

    flow.google.com refuses a submit with HTTP 200 and an error envelope whose payload
    is null. Only REASONS decide: a bare status is not a refusal.
    """
    for err in rpc_errors(text):
        if err.rpcid not in rpcids:
            continue
        route = f"batchexecute:{err.rpcid}"
        if err.reasons:
            log.info("migrated.submit_refused", rpc=err.rpcid, code=err.code, reasons=err.reasons)
        if UNUSUAL_ACTIVITY_REASON in err.reasons:
            billed = has_generation_record(text, err.rpcid)
            return WafRejectionError(
                detail=f"Flow refused the submit: {UNUSUAL_ACTIVITY_REASON} (gRPC {err.code})",
                route=route,
                charged="maybe" if billed else "no",
                next_action="reconcile" if billed else "wait",
                remediation_hint=(
                    "Flow flagged unusual activity, and a generation record appeared in the "
                    "same reply. Check the project in Flow before retrying."
                    if billed
                    else (
                        "Flow's bot check scored this browser profile as unusual activity; "
                        "the prompt is not the cause and nothing was charged. Wait a few "
                        "hours before retrying on this profile, or use another profile. "
                        "See KNOWN_ISSUES: PUBLIC_ERROR_UNUSUAL_ACTIVITY."
                    )
                ),
            )
        exempt = generation_record_exempts and has_generation_record(text, err.rpcid)
        quota = model_quota_reason(err.reasons)
        if quota is not None and not exempt:
            return ModelQuotaReachedError(
                detail=f"Flow refused the submit: {quota} (gRPC {err.code})",
                route=route,
            )
        denied = model_access_refusal([err])
        if denied is not None and not exempt:
            return denied
        safety = _match_content_safety_reason(err.reasons)
        if safety is not None:
            return ContentPolicyError(
                detail=f"Flow refused the submit: {safety} (gRPC {err.code})",
                route=route,
                remediation=content_safety_remediation(safety),
                charged="no",
            )
    return None
