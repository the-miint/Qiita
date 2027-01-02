import qiita_common
from fastapi.testclient import TestClient

from qiita_compute_orchestrator.main import app

client = TestClient(app)


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "qiita-compute-orchestrator"


def test_a_head_to_health_answers_200_with_the_content_length_of_the_get():
    """fastapi runs a GET route for a HEAD
    (https://github.com/fastapi/fastapi/releases/tag/0.170.0), and the orchestrator's
    routes keep fastapi's route class."""
    response = client.head("/health")
    assert response.status_code == 200
    assert response.headers["content-length"] == str(len(client.get("/health").content))


def test_dependencies_importable():
    assert qiita_common is not None
