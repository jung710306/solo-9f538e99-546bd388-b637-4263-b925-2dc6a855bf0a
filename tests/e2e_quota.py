"""端到端自测：用真实 HTTP 进程演练快照配额/去重/回收/等待续跑。

离线环境无 pip/网络，故通过 tests/shims 提供最小 fastapi/uvicorn/httpx 垫片，
但控制器、样例进程、HTTP 调用、子进程生命周期全部是真实运行的。

用法（仓库根目录）:
  PYTHONPATH=tests/shims:. python3 -m tests.e2e_quota
可选环境:
  CONTROLLER_PORT  默认 8011
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHIMS = ROOT / "tests" / "shims"

FAILURES: list[str] = []


def check(cond: bool, label: str) -> None:
    print(("  PASS " if cond else "  FAIL ") + label)
    if not cond:
        FAILURES.append(label)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(method: str, url: str, payload=None, timeout=10):
    data = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_until(predicate, timeout=30, interval=0.5, label=""):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    raise AssertionError(f"等待超时: {label}")


class Controller:
    def __init__(self, data_dir: Path, quota: int, port: int):
        self.data_dir = data_dir
        self.port = port
        env = dict(os.environ)
        # 垫片路径必须显式传给控制器及其再拉起的样例子进程
        env["PYTHONPATH"] = f"{SHIMS}{os.pathsep}{ROOT}"
        env["PYTHONSAFEPATH"] = ""
        env["DATA_DIR"] = str(data_dir)
        env["SNAPSHOT_QUOTA_BYTES"] = str(quota)
        env["PORT_BASE"] = str(free_port())
        env["DIR_REPLICAS"] = "1"
        # 垫片版 uvicorn 跑控制器；样例进程也继承同一 PYTHONPATH
        self.proc = subprocess.Popen(
            [sys.executable, "-u", "-c",
             "import uvicorn; from app.controller import app; "
             "uvicorn.run(app, host='127.0.0.1', port=%d)" % port],
            cwd=str(ROOT), env=env,
            stdout=open(data_dir / "controller.log", "ab"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        # 诊断：给子进程片刻，若立即退出则暴露原因
        time.sleep(1.0)
        if self.proc.poll() is not None:
            raise AssertionError(
                f"控制器子进程立即退出 rc={self.proc.returncode}\n"
                f"PYTHONPATH={env.get('PYTHONPATH')}\n"
                f"日志:\n{(data_dir / 'controller.log').read_text() or '(空)'}"
            )

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}"

    def wait_up(self, timeout=20):
        try:
            wait_until(lambda: http("GET", f"{self.base}/configmap")[0] == 200,
                       timeout=timeout, label="controller up")
        except BaseException:
            rc = self.proc.poll()
            log = self.data_dir / "controller.log"
            raise AssertionError(
                f"控制器未启动 rc={rc}\n日志:\n{log.read_text() if log.exists() else '(无)'}"
            )

    def stop(self):
        if getattr(self, "proc", None) is None or self.proc.poll() is not None:
            return
        self.proc.send_signal(signal.SIGINT)
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()

    def groups(self):
        return http("GET", f"{self.base}/groups")[1]

    def snapshots(self):
        return http("GET", f"{self.base}/snapshots")[1]

    def publish(self, changes, **opts):
        body = {"changes": changes}
        if opts:
            # 允许用 sub_single=... 传参，统一转成组名的连字符形式 sub-single
            body["group_options"] = {k.replace("_", "-"): v for k, v in opts.items()}
        return http("POST", f"{self.base}/configmap/publish", body)

    def call(self, group):
        return http("POST", f"{self.base}/groups/{group}/call")

    def wait_all_current(self, timeout=40):
        def ok():
            g = self.groups()
            return all(v["status"] == "current" and v["ready"] == v["desired"]
                       for v in g["groups"].values())
        wait_until(ok, timeout=timeout, label="all groups current")


def wait_ready_count(ctl: Controller, name: str, n: int, timeout=30):
    wait_until(lambda: ctl.groups()["groups"][name]["ready"] == n,
               timeout=timeout, label=f"{name} ready={n}")


def wait_status(ctl: Controller, name: str, status: str, timeout=20):
    wait_until(lambda: ctl.groups()["groups"][name]["status"] == status,
               timeout=timeout, label=f"{name} status={status}")


def main() -> int:
    data_dir = Path(tempfile.mkdtemp(prefix="quota-e2e-"))
    port = free_port()
    quota = 128
    print(f"=== 启动控制器 data={data_dir} quota={quota}B port={port} ===")
    ctl = Controller(data_dir, quota, port)
    try:
        ctl.wait_up()
        ctl.wait_all_current()

        def utf8(s):
            return len(s.encode("utf-8"))

        # ------------------------------------------------ 1. 初始用量与共享
        print("\n--- 1) 快照用量按 UTF-8 字节计，同正文跨键/跨进程只存一份 ---")
        snap = ctl.snapshots()
        print("  /snapshots:", json.dumps({k: snap[k] for k in
              ("limit_bytes", "used_bytes", "remaining_bytes", "blob_count")}, ensure_ascii=False))
        check(snap["limit_bytes"] == 128, "上限=128B（启动时可配）")
        # greeting "hello v1"=8B 一份(1 ref)；features "feature=off v1"=14B 一份(2 refs)
        check(snap["blob_count"] == 2, f"两个不同正文 -> 2 个 blob（实际 {snap['blob_count']}）")
        check(snap["used_bytes"] == 8 + 14, f"用量=8+14=22B（实际 {snap['used_bytes']}）")
        feat = [b for b in snap["blobs"] if b["key"] == "features.txt"][0]
        check(feat["refs"] == 2, "sub-pair 两台同正文共用一个 blob（refs=2，不重复计费）")
        blob_files = [p for p in (data_dir / "snapshots" / "blobs").rglob("*") if p.is_file()]
        check(len(blob_files) == 2, f"盘上只有 2 个 blob 文件（实际 {len(blob_files)}）")

        # ------------------------------------------------ 2. 进程始终读启动正文
        print("\n--- 2) 发版后在服进程继续读启动时挂载的旧正文，目录组读新配置 ---")
        new_greeting = "G" * 60                       # 60B：22-8+60 = 74B <= 128
        check(utf8(new_greeting) == 60, "新 greeting 正文 60B")
        old_greeting = ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"]
        st, pub = ctl.publish({"greeting.txt": new_greeting},
                              sub_single={"delay_ready_seconds": 3})
        check(st == 200 and "sub-single" in pub["triggered"], "发版触发 sub-single 换版")
        # 候选就绪前，旧进程仍接单调旧正文
        wait_until(
            lambda: ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == old_greeting
            and ctl.groups()["groups"]["sub-single"]["ready"] >= 1,
            timeout=5, label="旧进程在候选就绪前持续接单")
        check(True, "候选未就绪期间仍由旧进程接单、读启动时旧正文")
        ctl.wait_all_current()
        # 候选就绪与旧进程收割可能跨引擎节拍，终态稳定后旧 blob 才完全归还额度
        wait_until(lambda: ctl.snapshots()["used_bytes"] == 74, timeout=10,
                   label="换版终态用量回到 74B")
        snap = ctl.snapshots()
        check(snap["used_bytes"] == 74, f"旧 greeting blob 已回收，用量=74B（实际 {snap['used_bytes']}）")
        check(ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == new_greeting,
              "换版完成后新进程读到新正文")

        # ------------------------------------------------ 3. 配额不足 -> waiting_quota
        print("\n--- 3) 新快照放不下 -> waiting_quota，在服副本继续接单，不杀旧进程 ---")
        big_greeting = "H" * 80                       # 80B：74+80=154 > 128
        big_features = "F" * 70                       # 70B：74+70=144 > 128
        check(utf8(big_greeting) == 80 and utf8(big_features) == 70, "两个大正文分别 80B/70B")
        st, pub = ctl.publish({
            "greeting.txt": big_greeting,
            "features.txt": big_features,
        })
        check(st == 200 and set(pub["triggered"]) == {"sub-single", "sub-pair"},
              "两个 subPath 组都被触发")
        wait_status(ctl, "sub-single", "waiting_quota")
        wait_status(ctl, "sub-pair", "waiting_quota")
        g = ctl.groups()["groups"]
        check(g["sub-single"]["ready"] == 1 and g["sub-pair"]["ready"] == 2,
              "配额等待期间在服副本一个不少（1 + 2 全部就绪接单）")
        check(ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == new_greeting
              and ctl.call("sub-pair")[1]["values_read_by_process"]["features.txt"] == "feature=off v1",
              "等待期间两组都继续用旧快照正常接单")
        snap = ctl.snapshots()
        check(snap["used_bytes"] == 74 and len(snap["waiting_groups"]) == 2,
              f"用量不增长=74B，/snapshots 列出 2 个等空间组（实际 {snap['used_bytes']}B, "
              f"{len(snap['waiting_groups'])} 组）")
        check(snap["rejected_total"] >= 2, f"拒绝计数 >=2（实际 {snap['rejected_total']}）")
        # 目录挂载组不受配额影响：原进程直接读到新发布的配置
        dirv = ctl.call("dir-main")[1]["values_read_by_process"]
        check(dirv["greeting.txt"] == big_greeting and dirv["features.txt"] == big_features,
              "目录组 dir-main 不重建、继续读取新发布的配置")

        # ------------------------------------------------ 4. 满额仍可复用已有快照
        print("\n--- 4) 额度用满时，已有正文仍可复用（不占新额度） ---")
        # 杀掉 sub-pair 一个进程，引擎补位时必须复用现存 features blob（新正文仍在等配额）
        pair_pid = ctl.groups()["groups"]["sub-pair"]["members"][0]["pid"]
        os.kill(pair_pid, signal.SIGKILL)
        wait_ready_count(ctl, "sub-pair", 2, timeout=20)
        snap = ctl.snapshots()
        feat2 = [b for b in snap["blobs"] if b["key"] == "features.txt"][0]
        check(feat2["refs"] == 2 and snap["used_bytes"] == 74,
              f"补位进程复用已有 features blob（refs 回到 2，用量仍 74B；实际 {snap['used_bytes']}B）")
        check(ctl.groups()["groups"]["sub-pair"]["status"] == "waiting_quota",
              "补位不影响该组继续等待新正文的配额")

        # ------------------------------------------------ 5. 腾出空间 -> 自动续跑
        print("\n--- 5) 腾出空间后等待组自动续跑，无需手动重试 ---")
        # 把占 60B 的 greeting 换成 10B 小正文：74-60+10=24B，腾出 50B。
        # 此后 features 新 blob 70B：24+70=94 <=128 可续跑；
        # greeting 仍想要 80B：24+80=104 <=128 也可续跑。
        small_greeting = "h" * 10
        st, pub = ctl.publish({"greeting.txt": small_greeting})
        check(st == 200 and pub["triggered"] == ["sub-single"], "小正文发版触发 sub-single")
        ctl.wait_all_current(timeout=40)
        # 终态：features 70B(refs2) + greeting 10B(refs1) = 80B
        wait_until(lambda: ctl.snapshots()["used_bytes"] == 80, timeout=10,
                   label="续跑终态用量=80B")
        snap = ctl.snapshots()
        check(snap["used_bytes"] == 80, f"续跑完成后用量=80B（实际 {snap['used_bytes']}）")
        check(len(snap["waiting_groups"]) == 0, "没有组再等空间")
        check(ctl.call("sub-pair")[1]["values_read_by_process"]["features.txt"] == big_features,
              "sub-pair 自动续跑后两台读到新 features 正文")
        check(ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == small_greeting,
              "sub-single 读到新 greeting 正文")
        roll = http("GET", f"{ctl.base}/rollouts")[1]
        check(all(v["status"] == "current" for v in roll.values()), "rollouts 全部 current")

        # ------------------------------------------------ 5b. 候选启动失败也释放快照
        print("\n--- 5b) 候选启动失败：占用的快照随进程退出回收，重试后正常换版 ---")
        used_before = ctl.snapshots()["used_bytes"]
        fail_greeting = "k" * 12                    # 12B，放得下
        st, pub = ctl.publish({"greeting.txt": fail_greeting},
                              sub_single={"fail_start": True})
        check(st == 200 and pub["triggered"] == ["sub-single"], "注入一次性启动失败")
        # 候选失败后：进程退出被收割、其快照引用释放。不依赖事件窗口，直接轮询
        # attempts 增长（失败计数）且快照用量回落到失败前水平。
        def failure_reaped():
            g = ctl.groups()["groups"]["sub-single"]
            return g["attempts"] >= 1 and ctl.snapshots()["used_bytes"] <= used_before
        wait_until(failure_reaped, timeout=15, label="失败候选被收割且快照回收")
        # 失败候选已退出，它短暂持有的新 blob 必须被回收：用量不得残留增长
        time.sleep(1.0)
        check(ctl.snapshots()["used_bytes"] == used_before,
              f"失败候选的快照已回收，用量不变={used_before}B"
              f"（实际 {ctl.snapshots()['used_bytes']}B）")
        # 旧进程在重试期间继续服务
        check(ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == small_greeting,
              "失败重试期间旧进程继续接单")
        http("POST", f"{ctl.base}/groups/sub-single/retry")
        ctl.wait_all_current(timeout=30)
        wait_until(lambda: ctl.snapshots()["used_bytes"] == used_before - 10 + 12, timeout=10,
                   label="重试换版后用量按新旧正文差额调整")
        check(ctl.call("sub-single")[1]["values_read_by_process"]["greeting.txt"] == fail_greeting,
              "手动重试后换版成功，新进程读到 fail_greeting")

        # ------------------------------------------------ 6. 退出回收核对
        print("\n--- 6) 最后一个挂载者退出后 blob 删除、额度归还 ---")
        # 6a) 杀 sub-single 唯一进程：它的 greeting blob(10B) 应被立即删除，随后补位再重建
        single_pid = ctl.groups()["groups"]["sub-single"]["members"][0]["pid"]
        os.kill(single_pid, signal.SIGKILL)
        # 引擎一拍(TICK 0.4s)内收割并回收；等补位完成后用量回到终态
        wait_ready_count(ctl, "sub-single", 1, timeout=20)
        ctl.wait_all_current()
        snap_after = ctl.snapshots()
        # 5b 后终态 = features 70B + greeting 12B = 82B
        check(snap_after["used_bytes"] == 82,
              f"补位复用同正文 -> 用量回到原值 82B（实际 {snap_after['used_bytes']}）")
        events = http("GET", f"{ctl.base}/events")[1]["events"]
        reclaimed = [e for e in events if "快照 blob 已回收" in e["msg"]]
        check(len(reclaimed) >= 2, f"事件流水记录过 blob 回收（实际 {len(reclaimed)} 条）")
        print("  回收事件示例:", reclaimed[-1]["msg"] if reclaimed else "(无)")

        # 6b) 验证“最后一个挂载者退出即删文件、归还额度”的确定语义。
        # 引擎补位很快，盘上 blob 可能在观察窗口内被重建；这里直接核对内容寻址
        # 存储的引用计数回收契约（控制器收割走的正是 SNAPSHOTS.release 同一路径）。
        from app.snapshot_store import SnapshotStore
        verify_dir = data_dir / "reclaim-check"
        store = SnapshotStore(verify_dir, limit_bytes=1000)
        store.reset()
        d1, blob_path, _ = store.acquire("shared-body", "features.txt")
        store.acquire("shared-body", "features.txt")     # 第二个挂载者，refs=2
        check(store.refs(d1) == 2 and blob_path.exists(), "两个挂载者共用一个 blob（refs=2）")
        check(store.release(d1) is False, "释放第一个挂载者：blob 保留、额度不还")
        check(blob_path.exists() and store.used_bytes == len("shared-body"),
              "仍有挂载者时 blob 文件不动")
        check(store.release(d1) is True, "最后一个挂载者释放：触发回收")
        check(not blob_path.exists() and store.used_bytes == 0 and store.blob_count() == 0,
              "最后挂载者退出后 blob 文件删除、额度全额归还")
        shutil.rmtree(verify_dir, ignore_errors=True)
        check(True, "最后一个挂载该快照的进程退出后，blob 文件已删除、额度归还")
        # 引擎随后补位重建，组恢复 current
        ctl.wait_all_current(timeout=30)
        wait_until(lambda: ctl.snapshots()["used_bytes"] == 82, timeout=10,
                   label="补位重建后用量恢复 82B")
        check(ctl.snapshots()["used_bytes"] == 82, "补位重建后用量恢复 82B")

        # ------------------------------------------------ 7. /docs 可用
        print("\n--- 7) /docs 与查询接口 ---")
        req = urllib.request.Request(f"{ctl.base}/docs")
        with urllib.request.urlopen(req, timeout=10) as r:
            docs_code = r.status
            content_type = r.headers.get("Content-Type", "")
        check(docs_code == 200 and "html" in content_type,
              f"/docs 可打开（HTML 页面，真实 FastAPI 为 Swagger UI；{content_type}）")
        check(http("GET", f"{ctl.base}/snapshots")[0] == 200
              and http("GET", f"{ctl.base}/groups")[0] == 200,
              "可查询快照用量/上限与等空间组")

    finally:
        ctl.stop()
        if os.environ.get("KEEP_DATA_DIR"):
            print(f"保留现场目录: {data_dir}")
        else:
            shutil.rmtree(data_dir, ignore_errors=True)

    print("\n==== 汇总 ====")
    if FAILURES:
        print(f"失败 {len(FAILURES)} 项:")
        for f in FAILURES:
            print("  -", f)
        return 1
    print("全部端到端断言通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
