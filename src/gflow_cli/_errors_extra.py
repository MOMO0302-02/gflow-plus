"""Additional typed Flow errors ported from upstream v0.118-v0.120.

Kept in a companion module to stay within ``check_size.py``'s 2000-line ceiling
for ``errors.py``; public callers import every symbol from :mod:`gflow_cli.errors`.
"""

from __future__ import annotations

from typing import Any

from gflow_cli.errors import (
    Charged,
    ConfigurationError,
    GFlowError,
    InsufficientCreditsError,
)

#: Prefix of Flow's ErrorInfo reasons for a spent per-model daily limit, e.g.
#: ``PUBLIC_ERROR_PER_MODEL_DAILY_QUOTA_REACHED_UPGRADEABLE`` (#1999).
MODEL_QUOTA_REASON_PREFIX = "PUBLIC_ERROR_PER_MODEL_DAILY_QUOTA_REACHED"

#: Flow ErrorInfo reason when the account is not allowed to use a model (#2055).
MODEL_ACCESS_DENIED_REASON = "PUBLIC_ERROR_MODEL_ACCESS_DENIED"


def model_quota_reason(reasons: tuple[str, ...] | list[str]) -> str | None:
    """Return Flow's per-model quota reason, if the error frame carries one."""
    return next(
        (reason for reason in reasons if reason.startswith(MODEL_QUOTA_REASON_PREFIX)), None
    )


class ModelQuotaReachedError(GFlowError):
    """Flow refused a generation because its per-model daily quota is used up (#1999).

    A definite refusal with nothing generated and nothing charged. Exit 47 distinguishes
    a spent model limit (``next_action: wait``) from a maybe-charged network failure (6).
    """

    problem_type = "https://gflow-cli.dev/errors/model-quota-reached"
    charged = "no"
    next_action = "wait"
    title = "Flow's daily limit for this model is reached"
    model: str | None = None

    def __init__(self, detail: str = "", **kwargs: Any) -> None:
        super().__init__(detail, **kwargs)
        self._quota_hint_default = "remediation_hint" not in kwargs

    @property
    def remediation_hint(self) -> str:
        if getattr(self, "_quota_hint_default", False):
            return self._hint(self.model, self.charged)
        return self._remediation_hint

    @remediation_hint.setter
    def remediation_hint(self, value: str) -> None:
        self._quota_hint_default = False
        self._remediation_hint = value

    @staticmethod
    def _hint(model: str | None, charged: Charged) -> str:
        which = f"the {model} model" if model else "this model"
        if charged == "no":
            return (
                f"Flow's daily limit for {which} is used up, so nothing was generated and "
                "nothing was charged. Flow resets each model's limit 24 hours after the first "
                "generation in that limit, and a refused request does not count against it. "
                "Wait for the relevant limit to reset, or use another profile/model."
            )
        return (
            f"Flow's daily limit for {which} is used up, but this reply does not establish "
            "whether a generation was made or charged. Check the project before retrying."
        )

    def with_model(self, model: str) -> ModelQuotaReachedError:
        """Name the refused model in the hint, once the caller that knows it catches this."""
        self.model = model
        return self


class ModelAccessDeniedError(ConfigurationError):
    """Flow refused a submit because the account may not use the model (#2055).

    A named refusal (``PUBLIC_ERROR_MODEL_ACCESS_DENIED``) with nothing generated.
    Inherits :class:`ConfigurationError`'s exit code (11).
    """

    problem_type = "https://gflow-cli.dev/errors/model-access-denied"
    charged = "no"
    next_action = "fix_input"
    title = "Flow does not let this account use the model"
    _default_remediation = (
        "Choose another image model (`--model`, or the MCP `model` argument), "
        "for example `nano2`. `gflow models list` shows the models."
    )


class ProviderCreditsError(InsufficientCreditsError):
    """A third-party audio provider refused a request because the account's quota is spent."""

    problem_type = "https://gflow-cli.dev/errors/provider-credits"
    charged = "no"
    next_action = "wait"
    title = "Audio provider credits or quota exhausted"
    _default_remediation = (
        "Check the configured audio provider account balance or switch to a free source "
        "such as `openverse`."
    )
