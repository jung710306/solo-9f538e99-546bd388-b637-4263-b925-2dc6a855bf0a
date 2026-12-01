"""subPath 快照的内容寻址存储 + 字节配额管理（纯标准库，可独立单测）。

设计要点（对应演练语义）：
- 每个 subPath 进程启动时把所挂键的正文“复制挂载”成私有快照；本模块把正文
  按内容哈希存成 blob（内容寻址），同正文在盘上只存一份，跨组/跨键共用。
- 用量只统计正文按 UTF-8 编码后的字节数；blob 复用（refcount>1）不重复计费。
- 配额 SNAPSHOT_QUOTA_BYTES：<=0 或未设置表示不限；新 blob 放不下时拒绝创建，
  但已存在的 blob 始终可以复用（额度用满也能接同正文的新进程）。
- 进程实际退出后由控制器调用 release()，最后一个引用释放时删除 blob 并归还额度。
- blob 文件不可变；新正文 = 新哈希 = 新 blob，旧进程继续持有旧 blob，
  因此“进程始终读取启动时挂载的正文”天然成立。
"""
from __future__ import annotations

import hashlib
import os
import threading
from pathlib import Path


class QuotaExceeded(Exception):
    """新快照正文超出剩余配额，且该正文在存储中尚不存在（无法复用）。"""

    def __init__(self, text_bytes: int, used: int, limit: int):
        self.text_bytes = text_bytes
        self.used = used
        self.limit = limit
        super().__init__(
            f"快照配额不足：需要 {text_bytes}B，已用 {used}B/{limit}B，"
            f"剩余 {max(limit - used, 0)}B"
        )


class SnapshotStore:
    """线程安全的内容寻址快照存储。"""

    def __init__(self, root: Path, limit_bytes: int):
        self.root = Path(root)
        self.blobs_dir = self.root / "blobs"
        # <=0 视为不限额
        self.limit_bytes = int(limit_bytes) if limit_bytes and limit_bytes > 0 else 0
        self._lock = threading.RLock()
        # blob 哈希 -> 引用计数（当前存活的挂载进程数）
        self._refs: dict[str, int] = {}
        # blob 哈希 -> 最近一次挂载它的键名（仅用于可观测）
        self._keys: dict[str, str] = {}
        self.used_bytes = 0
        self.rejected_total = 0       # 累计因配额不足被拒绝的新快照次数
        self.last_rejected: dict | None = None

    # ------------------------------------------------------------ 初始化
    def reset(self) -> None:
        """清空快照目录与内存台账（控制器启动/演练复位时调用）。"""
        with self._lock:
            if self.root.exists():
                for child in sorted(self.root.rglob("*"), reverse=True):
                    if child.is_file() or child.is_symlink():
                        child.unlink()
                    elif child.is_dir():
                        child.rmdir()
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self._refs.clear()
            self._keys.clear()
            self.used_bytes = 0
            self.rejected_total = 0
            self.last_rejected = None

    @staticmethod
    def digest(text: str) -> str:
        return hashlib.sha1(text.encode("utf-8")).hexdigest()

    def _blob_path(self, digest: str) -> Path:
        # 分两级子目录，避免单目录条目过多
        return self.blobs_dir / digest[:2] / digest[2:4] / digest

    # ------------------------------------------------------------ 核心操作
    def acquire(self, text: str, key: str) -> tuple[str, Path, bool]:
        """为一个新进程挂载正文 text。

        返回 (digest, blob_path, reused)：
        - 正文已有 blob：refcount +1，不重复占额度，reused=True；
        - 新正文且放得下：写 blob、计费，reused=False；
        - 新正文且放不下：抛 QuotaExceeded，不留任何台账/文件。
        """
        data = text.encode("utf-8")
        digest = hashlib.sha1(data).hexdigest()
        size = len(data)
        with self._lock:
            if digest in self._refs:
                self._refs[digest] += 1
                self._keys[digest] = key
                return digest, self._blob_path(digest), True

            if self.limit_bytes and self.used_bytes + size > self.limit_bytes:
                self.rejected_total += 1
                self.last_rejected = {
                    "key": key, "bytes": size,
                    "used": self.used_bytes, "limit": self.limit_bytes,
                }
                raise QuotaExceeded(size, self.used_bytes, self.limit_bytes)

            path = self._blob_path(digest)
            path.parent.mkdir(parents=True, exist_ok=True)
            # 同哈希内容必然相同；用临时文件 + rename 保证落盘原子性
            tmp = path.with_name(f".{digest}.tmp-{os.getpid()}-{id(data)}")
            tmp.write_bytes(data)
            os.replace(tmp, path)
            self._refs[digest] = 1
            self._keys[digest] = key
            self.used_bytes += size
            return digest, path, False

    def note_rejected(self, text: str, key: str) -> None:
        """记录一次因配额不足而无法挂载新正文的预检拒绝（不改变任何台账）。"""
        data = text.encode("utf-8")
        with self._lock:
            self.rejected_total += 1
            self.last_rejected = {
                "key": key, "bytes": len(data),
                "used": self.used_bytes,
                "limit": self.limit_bytes or None,
            }

    def fits(self, text: str) -> bool:
        """新正文此刻能否挂载：已有 blob 恒为 True（可复用），否则看剩余额度。

        只做判定、不占额度；真正占位仍由 acquire() 完成。
        """
        data = text.encode("utf-8")
        digest = hashlib.sha1(data).hexdigest()
        with self._lock:
            if digest in self._refs:
                return True
            if not self.limit_bytes:
                return True
            return self.used_bytes + len(data) <= self.limit_bytes

    def release(self, digest: str) -> bool:
        """一个进程实际退出后释放它对快照的引用。

        最后一个引用释放时删除 blob 并归还额度。返回 blob 是否被回收。
        """
        with self._lock:
            n = self._refs.get(digest, 0)
            if n <= 0:
                return False
            n -= 1
            if n > 0:
                self._refs[digest] = n
                return False
            self._refs.pop(digest, None)
            self._keys.pop(digest, None)
            path = self._blob_path(digest)
            size = path.stat().st_size if path.exists() else 0
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            # 顺手清理空的分片目录
            parent = path.parent
            for _ in range(2):
                try:
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent
            self.used_bytes = max(0, self.used_bytes - size)
            return True

    # ------------------------------------------------------------ 可观测
    def refs(self, digest: str) -> int:
        with self._lock:
            return self._refs.get(digest, 0)

    def blob_count(self) -> int:
        with self._lock:
            return len(self._refs)

    def view(self) -> dict:
        with self._lock:
            blobs = [
                {
                    "digest": d[:8],
                    "digest_full": d,
                    "key": self._keys.get(d),
                    "bytes": self._blob_path(d).stat().st_size
                             if self._blob_path(d).exists() else 0,
                    "refs": self._refs[d],
                }
                for d in sorted(self._refs)
            ]
            limit = self.limit_bytes or None
            return {
                "root": str(self.root),
                "limit_bytes": limit,
                "used_bytes": self.used_bytes,
                "remaining_bytes": (limit - self.used_bytes) if limit else None,
                "limited": limit is not None,
                "blob_count": len(blobs),
                "blobs": blobs,
                "rejected_total": self.rejected_total,
                "last_rejected": self.last_rejected,
            }
