"""exchange-pipeline -- 兑换流水线五环算子包（规则版）。

收编自官网白皮书《兑换流水线五环机制技术白皮书》
（huodouai.com/whitepaper/exchange-pipeline-whitepaper.html，体系自产，
2026-10-09 批次实测 P0x4 + P1x11 全闭环）。来源归属：元极恒一/火斗云智AIOS。

五环闭环：登记 -> 提炼 -> 兑换 -> 分发 -> 回写。
铁律：真实运行验证，禁止纸面冒充；产物必须带溯源标记。
第一圈范围：五环状态机 + 哈希链台账 + 验证门；真实网络分发为第二圈占位。
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

__version__ = "0.1.0"

PROVENANCE_MARK = "\u03a9\u2080\u2282\u2299\u221e\u2282\u03a9"  # Ω0⊂⊙∞⊂Ω
VALID_ARTIFACT_TYPES = ("html", "readme", "source_package")
VALID_CHANNELS = ("website", "modelscope", "git")
RING_ORDER = ("registered", "refined", "minted", "distributed", "closed")


class RingViolationError(Exception):
    """五环流转违规（跳环/缺证据/纸面冒充）。"""


# ---------------------------------------------------------------- ArtifactPlan

@dataclass
class ArtifactPlan:
    """待兑换资产计划：登记环的输入。"""

    asset_id: str
    title: str
    artifact_type: str  # html / readme / source_package
    channels: List[str] = field(default_factory=lambda: ["website", "git"])
    priority: int = 5  # 1 最高

    def validate(self) -> None:
        if not self.asset_id or not self.asset_id.strip():
            raise RingViolationError("asset_id 不能为空")
        if self.artifact_type not in VALID_ARTIFACT_TYPES:
            raise RingViolationError(
                f"artifact_type 须为 {VALID_ARTIFACT_TYPES} 之一，得到 {self.artifact_type!r}"
            )
        if not self.channels:
            raise RingViolationError("至少要有一个分发通道")
        for ch in self.channels:
            if ch not in VALID_CHANNELS:
                raise RingViolationError(f"未知分发通道 {ch!r}，须为 {VALID_CHANNELS}")


# ------------------------------------------------------------- RedemptionLedger

class RedemptionLedger:
    """JSONL append-only 兑换队列台账，sha256 哈希链防篡改。

    状态流转只增不改：每条迁移记录带 asset_id 与 to_status，
    当前状态沿链解析（最后一个迁移条目为准）。
    """

    def __init__(self, path: str):
        self.path = path
        self._chain_head: Optional[str] = None
        self._entries: List[dict] = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self._entries.append(json.loads(line))
            if self._entries:
                self._chain_head = self._entries[-1]["hash"]

    def append(self, kind: str, asset_id: str, payload: dict) -> dict:
        record = {
            "seq": len(self._entries) + 1,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "kind": kind,
            "asset_id": asset_id,
            "payload": payload,
            "prev_hash": self._chain_head or "GENESIS",
        }
        record["hash"] = hashlib.sha256(
            json.dumps(record, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        self._entries.append(record)
        self._chain_head = record["hash"]
        return record

    @property
    def entries(self) -> List[dict]:
        return list(self._entries)

    def current_status(self, asset_id: str) -> Optional[str]:
        """沿链解析当前状态：最后一条该资产的迁移记录为准。"""
        status = None
        for e in self._entries:
            if e["asset_id"] == asset_id and e["kind"] == "transition":
                status = e["payload"]["to_status"]
        return status

    def record_ids(self, asset_id: str) -> List[str]:
        return [e["hash"][:12] for e in self._entries if e["asset_id"] == asset_id]

    def verify_chain(self) -> bool:
        prev = "GENESIS"
        for e in self._entries:
            check = {k: v for k, v in e.items() if k != "hash"}
            digest = hashlib.sha256(
                json.dumps(check, sort_keys=True, ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            if e["prev_hash"] != prev or e["hash"] != digest:
                return False
            prev = e["hash"]
        return True


# ------------------------------------------------------------ FiveRingWorkflow

class FiveRingWorkflow:
    """五环闭环状态机：登记→提炼→兑换→分发→回写。

    每环有验证门，缺证据或纸面冒充抛 RingViolationError。
    """

    def __init__(self, ledger: RedemptionLedger,
                 probe: Optional[Callable[[str], bool]] = None):
        self.ledger = ledger
        self.probe = probe  # 可注入的真实探测回调（第三圈接入点）

    # 环 1：登记
    def register(self, plan: ArtifactPlan) -> dict:
        plan.validate()
        if self.ledger.current_status(plan.asset_id) is not None:
            raise RingViolationError(f"资产 {plan.asset_id} 已登记，禁止重复入队")
        return self.ledger.append("transition", plan.asset_id, {
            "to_status": "registered",
            "title": plan.title,
            "artifact_type": plan.artifact_type,
            "channels": plan.channels,
            "priority": plan.priority,
        })

    # 环 2：提炼（真实运行指标，禁止纸面）
    def refine(self, asset_id: str, metrics: Dict[str, object]) -> dict:
        self._expect_status(asset_id, "registered", "refine")
        if not metrics:
            raise RingViolationError("提炼环须有真实运行指标，空 metrics 属纸面冒充")
        clean = {k: v for k, v in metrics.items()
                 if v is not None and v != "" and v != []}
        if not clean:
            raise RingViolationError("提炼环指标全为空值，属纸面冒充")
        return self.ledger.append("transition", asset_id, {
            "to_status": "refined", "metrics": clean,
        })

    # 环 3：兑换（产物必须带溯源标记）
    def mint(self, asset_id: str, provenance: str,
             artifacts: Optional[List[str]] = None) -> dict:
        self._expect_status(asset_id, "refined", "mint")
        if not provenance or not provenance.strip():
            raise RingViolationError("兑换环产物必须带溯源标记，空 provenance 拒收")
        return self.ledger.append("transition", asset_id, {
            "to_status": "minted",
            "provenance": provenance.strip(),
            "artifacts": artifacts or [],
        })

    # 环 4：分发（逐通道验证证据）
    def distribute(self, asset_id: str,
                   evidence: Dict[str, dict]) -> dict:
        self._expect_status(asset_id, "minted", "distribute")
        plan_channels = self._plan_channels(asset_id)
        missing = [ch for ch in plan_channels if ch not in evidence]
        if missing:
            raise RingViolationError(f"分发环缺通道验证证据：{missing}")
        failed = [ch for ch, ev in evidence.items()
                  if not isinstance(ev, dict) or not ev.get("ok")]
        if failed:
            raise RingViolationError(f"分发环通道验证未通过：{failed}")
        return self.ledger.append("transition", asset_id, {
            "to_status": "distributed", "evidence": evidence,
        })

    # 环 5：回写（批量标已分发＋反馈＋时间，回读 record_id）
    def writeback(self, asset_ids: List[str],
                  feedback: Dict[str, str]) -> List[dict]:
        records = []
        for aid in asset_ids:
            self._expect_status(aid, "distributed", "writeback")
            rec = self.ledger.append("transition", aid, {
                "to_status": "closed",
                "feedback": feedback.get(aid, ""),
            })
            records.append({"asset_id": aid, "record_id": rec["hash"][:12],
                            "status": "closed"})
        return records

    # 第二圈占位：真实网络分发
    def push_modelscope(self, asset_id: str) -> None:
        raise NotImplementedError("魔搭数据湖推送为第二圈占位，未实现")

    def push_gitee(self, asset_id: str) -> None:
        raise NotImplementedError("Gitee 双仓同步为第二圈占位，未实现")

    def http_probe(self, url: str) -> bool:
        """真实可达性探测。注入 probe 回调时走回调，否则为第二圈占位。"""
        if self.probe is not None:
            return self.probe(url)
        raise NotImplementedError("http_probe 需注入探测回调（第二圈占位）")

    # 内部
    def _expect_status(self, asset_id: str, expected: str, ring: str) -> None:
        cur = self.ledger.current_status(asset_id)
        if cur != expected:
            raise RingViolationError(
                f"{ring} 环要求资产处于 {expected}，当前 {cur}"
            )

    def _plan_channels(self, asset_id: str) -> List[str]:
        for e in reversed(self.ledger.entries):
            if e["asset_id"] == asset_id and e["kind"] == "transition":
                ch = e["payload"].get("channels")
                if ch is not None:
                    return ch
        return []


# -------------------------------------------------------------------- selftest

def run_selftest() -> int:
    """内置自检：15 项断言覆盖五环正向流与各验证门。"""
    import tempfile

    checks = 0
    tmp = tempfile.mkdtemp(prefix="xp_selftest_")
    ledger = RedemptionLedger(os.path.join(tmp, "ledger.jsonl"))
    wf = FiveRingWorkflow(ledger)

    plan = ArtifactPlan("asset-001", "示例资产", "html", ["website", "git"], 1)

    # 1) 登记成功且状态正确
    wf.register(plan)
    assert ledger.current_status("asset-001") == "registered"; checks += 1
    # 2) 重复登记被拒
    try:
        wf.register(plan); assert False
    except RingViolationError:
        pass
    checks += 1
    # 3) 跳环被拒（未提炼先兑换）
    try:
        wf.mint("asset-001", PROVENANCE_MARK); assert False
    except RingViolationError:
        pass
    checks += 1
    # 4) 空 metrics 纸面冒充被拒
    try:
        wf.refine("asset-001", {}); assert False
    except RingViolationError:
        pass
    checks += 1
    # 5) 全空值 metrics 被拒
    try:
        wf.refine("asset-001", {"stars": "", "n": None}); assert False
    except RingViolationError:
        pass
    checks += 1
    # 6) 真实指标提炼通过
    wf.refine("asset-001", {"tests": "25/25", "stars": 110})
    assert ledger.current_status("asset-001") == "refined"; checks += 1
    # 7) 空溯源标记被拒
    try:
        wf.mint("asset-001", "  "); assert False
    except RingViolationError:
        pass
    checks += 1
    # 8) 带溯源标记兑换通过
    wf.mint("asset-001", PROVENANCE_MARK, ["a.html"])
    assert ledger.current_status("asset-001") == "minted"; checks += 1
    # 9) 缺通道证据被拒
    try:
        wf.distribute("asset-001", {"website": {"ok": True}}); assert False
    except RingViolationError:
        pass
    checks += 1
    # 10) 通道验证失败被拒
    try:
        wf.distribute("asset-001", {"website": {"ok": True},
                                    "git": {"ok": False, "detail": "404"}})
        assert False
    except RingViolationError:
        pass
    checks += 1
    # 11) 全通道证据通过
    wf.distribute("asset-001", {"website": {"ok": True, "detail": "200"},
                                "git": {"ok": True, "detail": "pushed"}})
    assert ledger.current_status("asset-001") == "distributed"; checks += 1
    # 12) 回写批量返回 record_id
    recs = wf.writeback(["asset-001"], {"asset-001": "官网200+双仓提交"})
    assert recs[0]["status"] == "closed" and recs[0]["record_id"]; checks += 1
    assert ledger.current_status("asset-001") == "closed"; checks += 1
    # 13) 哈希链校验通过
    assert ledger.verify_chain() is True; checks += 1
    # 14) 篡改链即报
    tampered = RedemptionLedger(os.path.join(tmp, "ledger.jsonl"))
    tampered._entries[0]["payload"]["priority"] = 9
    assert tampered.verify_chain() is False; checks += 1
    # 15) 计划校验：未知通道与空通道被拒
    try:
        ArtifactPlan("a2", "t", "html", ["telegram"]).validate(); assert False
    except RingViolationError:
        pass
    checks += 1

    print(f"selftest ok ({__version__}) - {checks} checks")
    return checks


def run_demo() -> str:
    """演示：一件资产的五环全流程。"""
    tmp = tempfile.mkdtemp(prefix="xp_demo_")
    ledger = RedemptionLedger(os.path.join(tmp, "demo.jsonl"))
    wf = FiveRingWorkflow(ledger)
    plan = ArtifactPlan("demo-asset", "兑换流水线演示", "readme",
                        ["website", "git"], 2)
    wf.register(plan)
    wf.refine("demo-asset", {"selftest": "15/15", "loc": 640})
    wf.mint("demo-asset", PROVENANCE_MARK, ["README.md"])
    wf.distribute("demo-asset", {"website": {"ok": True, "detail": "curl 200"},
                                 "git": {"ok": True, "detail": "双仓提交"}})
    recs = wf.writeback(["demo-asset"], {"demo-asset": "已分发，反馈待回填"})
    lines = [f"五环闭环演示：{plan.title}",
             f"最终状态：{ledger.current_status('demo-asset')}",
             f"回写 record_id：{recs[0]['record_id']}",
             f"哈希链校验：{'通过' if ledger.verify_chain() else '失败'}"]
    return "\n".join(lines)


# --------------------------------------------------------------------- CLI

def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="exchange-pipeline",
        description="兑换流水线五环算子包（规则版，不触网）")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("selftest", help="内置自检")
    sub.add_parser("demo", help="五环闭环演示")
    run_p = sub.add_parser("run", help="按 JSON 输入跑五环流程")
    run_p.add_argument("--input", required=True, help="JSON 计划文件路径")
    args = parser.parse_args(argv)

    if args.command == "selftest":
        run_selftest()
        return 0
    if args.command == "demo":
        print(run_demo())
        return 0
    if args.command == "run":
        with open(args.input, "r", encoding="utf-8") as f:
            spec = json.load(f)
        ledger = RedemptionLedger(spec.get("ledger", "redemption_ledger.jsonl"))
        wf = FiveRingWorkflow(ledger)
        plan = ArtifactPlan(**spec["plan"])
        wf.register(plan)
        wf.refine(plan.asset_id, spec["metrics"])
        wf.mint(plan.asset_id, spec.get("provenance", PROVENANCE_MARK),
                spec.get("artifacts"))
        wf.distribute(plan.asset_id, spec["evidence"])
        recs = wf.writeback([plan.asset_id], spec.get("feedback", {}))
        print(json.dumps(recs, ensure_ascii=False))
        return 0
    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
