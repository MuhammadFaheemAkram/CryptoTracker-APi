"""
The ONE error shape (app/core/exceptions.py), as a model, so /openapi.json
documents it (from DevJourney's Phase 8). Before, FastAPI documented its own default for 422,
{"detail": [{"loc": ..., "msg": ..., "type": ...}]}, which is NOT what this
API sends: a client generated from the schema (OpenAPI Generator for
Kotlin or Swift) would have failed to parse every error. Found by
Schemathesis in DevJourney.
"""

from pydantic import BaseModel, ConfigDict, Field


class FieldError(BaseModel):
    field: str | None = Field(description="The field, dotted for nested ones (`coins.0.id`); null for the whole body.")
    location: str | None = Field(description="body | query | path | header")
    message: str


class ErrorResponse(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"examples": [{"detail": "No coin with the id 'bitcoin2'.", "code": "NOT_FOUND", "requestId": "5f2c9a0e..."}]}
    )

    detail: str = Field(description="For people: may change wording any time.")
    code: str = Field(description="For code: the contract (NOT_FOUND, VALIDATION_ERROR, RATE_LIMITED, ...).")
    errors: list[FieldError] | None = Field(default=None, description="Only for VALIDATION_ERROR: each bad field.")
    requestId: str = Field(description="Also in the X-Request-ID header: quote it in a bug report.")
