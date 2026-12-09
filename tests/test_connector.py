from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock

import asyncssh

from taskspec.connector import SshConfig, SshConnector


class TestSshFileSize(unittest.IsolatedAsyncioTestCase):
    def make_connector(self, sftp):
        connection = MagicMock()
        connection.start_sftp_client.return_value.__aenter__.return_value = sftp
        connector = SshConnector(SshConfig(host="unused", base_dir="/remote"))
        connector._get_conn = AsyncMock(return_value=connection)
        return connector

    async def test_file_size_uses_sftp_stat(self):
        sftp = SimpleNamespace(stat=AsyncMock(return_value=SimpleNamespace(size=5)))
        connector = self.make_connector(sftp)
        self.assertEqual(await connector.get_file_size("/remote/output.txt"), 5)
        sftp.stat.assert_awaited_once_with("/remote/output.txt")

    async def test_missing_file_raises_file_not_found(self):
        sftp = SimpleNamespace(stat=AsyncMock(side_effect=asyncssh.SFTPNoSuchFile("missing")))
        connector = self.make_connector(sftp)
        with self.assertRaises(FileNotFoundError):
            await connector.get_file_size("/remote/missing.txt")

    async def test_other_sftp_errors_are_preserved(self):
        sftp = SimpleNamespace(stat=AsyncMock(side_effect=asyncssh.SFTPPermissionDenied("denied")))
        connector = self.make_connector(sftp)
        with self.assertRaises(asyncssh.SFTPPermissionDenied):
            await connector.get_file_size("/remote/private.txt")
