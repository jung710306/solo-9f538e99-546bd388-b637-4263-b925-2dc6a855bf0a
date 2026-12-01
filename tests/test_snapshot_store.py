"""SnapshotStore 单元测试（纯标准库，python3 -m unittest 即可）。"""
import shutil
import tempfile
import unittest
from pathlib import Path

from app.snapshot_store import QuotaExceeded, SnapshotStore


class SnapshotStoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="snap-test-"))
        self.store = SnapshotStore(self.tmp / "snapshots", limit_bytes=100)
        self.store.reset()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_usage_counts_utf8_bytes(self):
        # 3 个汉字 UTF-8 = 9 字节
        d, path, reused = self.store.acquire("你好啊", "greeting.txt")
        self.assertFalse(reused)
        self.assertEqual(self.store.used_bytes, 9)
        self.assertTrue(path.exists())
        self.assertEqual(path.read_bytes(), "你好啊".encode("utf-8"))

    def test_identical_body_stored_once_with_refs(self):
        d1, p1, r1 = self.store.acquire("same body", "a.txt")
        d2, p2, r2 = self.store.acquire("same body", "b.txt")  # 跨键
        self.assertEqual(d1, d2)
        self.assertEqual(p1, p2)
        self.assertFalse(r1)
        self.assertTrue(r2)
        self.assertEqual(self.store.used_bytes, len("same body".encode()))
        self.assertEqual(self.store.blob_count(), 1)
        self.assertEqual(self.store.refs(d1), 2)
        # 盘上确实只有一份 blob 文件
        blobs = list(self.store.blobs_dir.rglob("*"))
        files = [b for b in blobs if b.is_file()]
        self.assertEqual(len(files), 1)

    def test_quota_blocks_new_but_allows_reuse(self):
        d1, _, _ = self.store.acquire("x" * 60, "k1.txt")
        self.assertEqual(self.store.used_bytes, 60)
        # 新正文 50B：60+50 > 100，拒绝且不留台账/文件
        with self.assertRaises(QuotaExceeded):
            self.store.acquire("y" * 50, "k2.txt")
        self.assertEqual(self.store.used_bytes, 60)
        self.assertEqual(self.store.blob_count(), 1)
        self.assertEqual(self.store.rejected_total, 1)
        # 额度已满，但已有正文仍可复用、不占额外额度
        d2, _, reused = self.store.acquire("x" * 60, "k3.txt")
        self.assertEqual(d2, d1)
        self.assertTrue(reused)
        self.assertEqual(self.store.used_bytes, 60)
        self.assertEqual(self.store.refs(d1), 2)

    def test_release_reclaims_only_after_last_ref(self):
        d1, p1, _ = self.store.acquire("shared", "k1.txt")
        d2, p2, _ = self.store.acquire("shared", "k2.txt")
        d3, p3, _ = self.store.acquire("other!!", "k3.txt")
        size_shared = len("shared".encode())
        size_other = len("other!!".encode())
        self.assertEqual(self.store.used_bytes, size_shared + size_other)
        # 释放第一个引用：blob 仍在、额度不还
        self.assertFalse(self.store.release(d1))
        self.assertTrue(p1.exists())
        self.assertEqual(self.store.used_bytes, size_shared + size_other)
        # 最后一个挂载者退出：删除 blob、归还额度
        self.assertTrue(self.store.release(d2))
        self.assertFalse(p1.exists())
        self.assertEqual(self.store.used_bytes, size_other)
        self.assertEqual(self.store.refs(d1), 0)
        # 再释放一次是 no-op
        self.assertFalse(self.store.release(d1))

    def test_fits_is_non_reserving(self):
        self.store.acquire("x" * 60, "k1.txt")
        self.assertFalse(self.store.fits("y" * 50))
        self.assertTrue(self.store.fits("x" * 60))  # 已有 -> 可复用
        # fits 不改变任何台账
        self.assertEqual(self.store.used_bytes, 60)
        self.assertEqual(self.store.blob_count(), 1)

    def test_unlimited_when_limit_zero(self):
        store = SnapshotStore(self.tmp / "unlim", limit_bytes=0)
        store.reset()
        big = "z" * 5000
        d, _, reused = store.acquire(big, "k.txt")
        self.assertFalse(reused)
        self.assertEqual(store.used_bytes, 5000)
        self.assertIsNone(store.view()["limit_bytes"])
        self.assertIsNone(store.view()["remaining_bytes"])

    def test_view_shape(self):
        self.store.acquire("abc", "k1.txt")
        self.store.acquire("abc", "k2.txt")
        v = self.store.view()
        self.assertEqual(v["limit_bytes"], 100)
        self.assertEqual(v["used_bytes"], 3)
        self.assertEqual(v["remaining_bytes"], 97)
        self.assertTrue(v["limited"])
        self.assertEqual(v["blob_count"], 1)
        self.assertEqual(v["blobs"][0]["refs"], 2)
        self.assertEqual(v["blobs"][0]["key"], "k2.txt")


if __name__ == "__main__":
    unittest.main(verbosity=2)
