import ast
from pathlib import Path

import payments_service

ROOT = Path(payments_service.__file__).parent


def test_payment_endpoints_only_call_the_service() -> None:
    endpoints = {"create_payment": "create", "get_payment": "get"}
    router = ast.parse((ROOT / "api/v1/router.py").read_text())
    found = set()
    for node in router.body:
        if not isinstance(node, ast.AsyncFunctionDef) or node.name not in endpoints:
            continue
        found.add(node.name)
        method = "post" if node.name == "create_payment" else "get"
        assert any(
            isinstance(decorator, ast.Call) and ast.unparse(decorator.func) == f"router.{method}"
            for decorator in node.decorator_list
        ), node.name
        assert len(node.body) == 1, node.name
        statement = node.body[0]
        assert isinstance(statement, ast.Return)
        assert isinstance(statement.value, ast.Await)
        call = statement.value.value
        assert isinstance(call, ast.Call)
        assert ast.unparse(call.func) == f"service.{endpoints[node.name]}"
        assert all(isinstance(arg, ast.Name) for arg in call.args) and not call.keywords
    assert found == set(endpoints)


def test_domain_has_no_versioned_transport_names() -> None:
    files = list(ROOT.rglob("domain/*.py"))
    assert files
    for path in files:
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert not node.value.startswith(("payment.process.", "payment.dead.")), path
