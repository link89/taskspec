import unittest
import tempfile
from types import SimpleNamespace

import h11
import httpx

from taskspec.api import make_fastapi_app
from taskspec.connector import LocalConnector
from taskspec.schema import SpecData, TaskData, TaskInput
from taskspec.service.spec import SpecService


class DummyRootService:
    def init(self) -> None:
        return None

    def get_spec_service(self, spec_name: str):
        return DummySpecService()


class DummySpecService:
    async def get_task_async(self, task_id: str, wait: int = 0):
        return SimpleNamespace(task_data=TaskData(id=task_id, created_at=1, updated_at=2))

    async def get_task_full_dir(self, task_id: str):
        return f"/remote/tasks/{task_id}"

    async def get_task_file(self, task_id: str, file_path: str, offset: int = 0):
        raise FileNotFoundError(f"File not found: {file_path}")

    async def get_task_file_size(self, task_id: str, file_path: str):
        raise FileNotFoundError(f"File not found: {file_path}")


class TestApi(unittest.IsolatedAsyncioTestCase):
    async def test_get_task_returns_documented_full_task_dir(self):
        app = make_fastapi_app("", root_service=DummyRootService())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            response = await client.get("/specs/demo/tasks/task-1")
            openapi = (await client.get("/openapi.json")).json()

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {
            "id": "task-1", "state": 0, "created_at": 1, "updated_at": 2,
            "slurm_job": None, "full_task_dir": "/remote/tasks/task-1",
        })
        schema_ref = openapi["paths"]["/specs/{spec_name}/tasks/{task_id}"]["get"][
            "responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
        schema = openapi["components"]["schemas"][schema_ref.rsplit("/", 1)[-1]]
        self.assertNotIn("full_task_dir", schema["required"])
        self.assertEqual(schema["properties"]["full_task_dir"]["default"], "")
        self.assertEqual(schema["properties"]["full_task_dir"]["type"], "string")
        self.assertIn("description", schema["properties"]["full_task_dir"])
        self.assertEqual(TaskData(id="old", created_at=1, updated_at=2).full_task_dir, "")

    async def test_constants_endpoint_returns_task_state_mappings(self):
        app = make_fastapi_app("", root_service=DummyRootService())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            response = await client.get("/constants")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "task_state_to_name": {
                    "0": "IDLE",
                    "1": "SUBMITTED",
                    "2": "SUCCEEDED",
                    "3": "FAILED",
                    "4": "ERROR",
                },
                "task_name_to_state": {
                    "IDLE": 0,
                    "SUBMITTED": 1,
                    "SUCCEEDED": 2,
                    "FAILED": 3,
                    "ERROR": 4,
                },
            },
        )

    async def test_get_task_file_returns_404_for_missing_file(self):
        app = make_fastapi_app("", root_service=DummyRootService())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            response = await client.get(
                "/specs/demo/tasks/task-1/files/output.txt",
                headers={"Authorization": "Bearer test:key"},
            )

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json(), {"detail": "File not found: output.txt"})


class TestTaskFileRanges(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        service = SpecService(
            "demo", directory.name,
            SpecData(name="demo", executor="local", on_demand={"entrypoint": "unused"}),
            SimpleNamespace(connector=LocalConnector(directory.name)),
            "http://testserver",
        )
        task = await service.create_task(TaskInput(submit=False, files=[
            {"name": "output.txt", "content": "hello"},
            {"name": "empty.txt", "content": ""},
        ]))
        root = SimpleNamespace(get_spec_service=lambda name: service, init=lambda: None)
        app = make_fastapi_app("", root_service=root)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver",
        )
        self.addAsyncCleanup(self.client.aclose)
        self.files_url = f"/specs/demo/tasks/{task.id}/files/"

    def assert_valid_http_framing(self, response):
        # ASGITransport does not enforce Content-Length, whereas Uvicorn's h11
        # encoder rejects a response which ends before the declared length.
        connection = h11.Connection(h11.SERVER)
        connection.receive_data(b"GET / HTTP/1.1\r\nHost: testserver\r\n\r\n")
        connection.next_event()
        connection.next_event()
        connection.send(h11.Response(
            status_code=response.status_code, headers=list(response.headers.items()),
        ))
        connection.send(h11.Data(data=response.content))
        connection.send(h11.EndOfMessage())

    async def test_ranges_return_exact_headers_and_body(self):
        cases = [
            ("bytes=0-1", b"he", "bytes 0-1/5"),
            ("bytes=2-", b"llo", "bytes 2-4/5"),
            ("bytes=0-99", b"hello", "bytes 0-4/5"),
            ("bytes=3-99", b"lo", "bytes 3-4/5"),
            ("bytes=4-4", b"o", "bytes 4-4/5"),
        ]
        for value, content, content_range in cases:
            with self.subTest(range=value):
                response = await self.client.get(
                    self.files_url + "output.txt", headers={"Range": value},
                )
                self.assertEqual(response.status_code, 206)
                self.assertEqual(response.content, content)
                self.assertEqual(response.headers["content-range"], content_range)
                self.assertEqual(response.headers["content-length"], str(len(content)))
                self.assertEqual(response.headers["accept-ranges"], "bytes")
                self.assert_valid_http_framing(response)

    async def test_unsatisfiable_ranges_report_file_size(self):
        for filename, value, size in [
            ("output.txt", "bytes=5-", 5),
            ("output.txt", "bytes=9-12", 5),
            ("empty.txt", "bytes=0-99", 0),
        ]:
            with self.subTest(file=filename, range=value):
                response = await self.client.get(
                    self.files_url + filename, headers={"Range": value},
                )
                self.assertEqual(response.status_code, 416)
                self.assertEqual(response.headers["content-range"], f"bytes */{size}")
                self.assert_valid_http_framing(response)

    async def test_range_for_missing_file_returns_404(self):
        response = await self.client.get(
            self.files_url + "missing.txt", headers={"Range": "bytes=0-99"},
        )
        self.assertEqual(response.status_code, 404)

    async def test_downloads_without_range_preserve_offset_behavior(self):
        for offset, content in [(0, b"hello"), (2, b"llo"), (9, b"")]:
            with self.subTest(offset=offset):
                response = await self.client.get(
                    self.files_url + "output.txt", params={"offset": offset},
                )
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.content, content)
                self.assertNotIn("content-range", response.headers)
                self.assert_valid_http_framing(response)

    async def test_range_and_nonzero_offset_are_rejected(self):
        response = await self.client.get(
            self.files_url + "output.txt", params={"offset": 1},
            headers={"Range": "bytes=0-1"},
        )
        self.assertEqual(response.status_code, 400)

if __name__ == "__main__":
    unittest.main()
