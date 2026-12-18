from fastapi import APIRouter, Depends, FastAPI
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse

from payments_service.modules.payments.presentation.http.router import require_api_key


def register_docs(app: FastAPI, *, api_key: str) -> None:
    router = APIRouter(include_in_schema=False, dependencies=[Depends(require_api_key(api_key))])

    @router.get("/openapi.json")
    async def openapi() -> JSONResponse:
        return JSONResponse(app.openapi(), headers={"Cache-Control": "no-store"})

    @router.get("/docs")
    async def swagger() -> HTMLResponse:
        # The browser can render an exported copy without a second authenticated request.
        page = get_swagger_ui_html(
            openapi_url="",
            title="Payments API",
            swagger_favicon_url="data:,",
            swagger_ui_parameters={"spec": app.openapi(), "validatorUrl": None},
        )
        page.headers["Cache-Control"] = "no-store"
        page.headers["Referrer-Policy"] = "no-referrer"
        page.headers["Content-Security-Policy"] = (
            "default-src 'none'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; "
            "script-src 'unsafe-inline' https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/; "
            "style-src 'unsafe-inline' https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/; "
            "img-src data:"
        )
        return page

    app.include_router(router)
