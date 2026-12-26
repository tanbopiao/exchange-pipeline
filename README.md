# exchange-pipeline

兑换流水线五环算子包（规则版，纯标准库）：把白皮书《兑换流水线五环机制技术白皮书》
的五环闭环——**登记 → 提炼 → 兑换 → 分发 → 回写**——收编为可复用的状态机与台账。

> 白皮书发布页：<https://www.huodouai.com/whitepaper/exchange-pipeline-whitepaper.html>
> 来源归属：元极恒一 / 火斗云智AIOS 自产白皮书（2026-10-09 批次实测 P0×4＋P1×11 全闭环）。

## 能力

- `RedemptionLedger`：JSONL append-only 兑换队列台账，sha256 哈希链防篡改，状态沿链解析
- `FiveRingWorkflow`：五环状态机，每环验证门——提炼须真实运行指标（禁止纸面冒充）、
  兑换须带溯源标记、分发须逐通道验证证据、回写批量返回 record_id
- `ArtifactPlan`：资产计划校验（形态枚举＋分发通道白名单）
- CLI：`exchange-pipeline run/demo/verify/selftest`
- 第二圈占位（如实抛 `NotImplementedError`）：魔搭推送、Gitee 双仓同步、http 探测（可注入回调）

## 安装

```bash
pip install exchange-pipeline
```

## 与其他包分域

- patrol-sop：定时巡检报告；sched-registry：调度注册与配置治理
- 本包只管「资产 → 可见成果 → 分发 → 回写」的兑换闭环状态机

License: Apache-2.0
