import os, tempfile, unittest
from exchange_pipeline import (ArtifactPlan, FiveRingWorkflow,
                              RedemptionLedger, RingViolationError,
                              PROVENANCE_MARK)


def fresh(tmp, name="l.jsonl"):
    return FiveRingWorkflow(RedemptionLedger(os.path.join(tmp, name)))


class TestFiveRings(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="xp_t_")
        self.wf = fresh(self.tmp)
        self.plan = ArtifactPlan("a1", "资产", "html", ["website", "git"], 1)

    def to_minted(self, wf, aid="a1"):
        wf.register(ArtifactPlan(aid, "资产", "html", ["website", "git"], 1))
        wf.refine(aid, {"tests": "ok"})
        wf.mint(aid, PROVENANCE_MARK)

    def test_full_flow(self):
        self.to_minted(self.wf)
        self.wf.distribute("a1", {"website": {"ok": True}, "git": {"ok": True}})
        recs = self.wf.writeback(["a1"], {"a1": "done"})
        self.assertEqual(recs[0]["status"], "closed")
        self.assertEqual(self.wf.ledger.current_status("a1"), "closed")

    def test_duplicate_register(self):
        self.wf.register(self.plan)
        with self.assertRaises(RingViolationError):
            self.wf.register(self.plan)

    def test_empty_metrics(self):
        self.wf.register(self.plan)
        with self.assertRaises(RingViolationError):
            self.wf.refine("a1", {})

    def test_blank_metrics_rejected(self):
        self.wf.register(self.plan)
        with self.assertRaises(RingViolationError):
            self.wf.refine("a1", {"k": None, "j": ""})

    def test_skip_ring(self):
        self.wf.register(self.plan)
        with self.assertRaises(RingViolationError):
            self.wf.distribute("a1", {"website": {"ok": True}, "git": {"ok": True}})

    def test_blank_provenance(self):
        self.wf.register(self.plan)
        self.wf.refine("a1", {"x": 1})
        with self.assertRaises(RingViolationError):
            self.wf.mint("a1", "")

    def test_missing_channel_evidence(self):
        self.to_minted(self.wf)
        with self.assertRaises(RingViolationError):
            self.wf.distribute("a1", {"website": {"ok": True}})

    def test_failed_channel(self):
        self.to_minted(self.wf)
        with self.assertRaises(RingViolationError):
            self.wf.distribute("a1", {"website": {"ok": True},
                                      "git": {"ok": False}})

    def test_writeback_requires_distributed(self):
        with self.assertRaises(RingViolationError):
            self.wf.writeback(["ghost"], {})

    def test_invalid_channel(self):
        with self.assertRaises(RingViolationError):
            ArtifactPlan("a2", "t", "html", ["slack"]).validate()

    def test_invalid_artifact_type(self):
        with self.assertRaises(RingViolationError):
            ArtifactPlan("a2", "t", "video", ["git"]).validate()

    def test_empty_channels(self):
        with self.assertRaises(RingViolationError):
            ArtifactPlan("a2", "t", "html", []).validate()

    def test_chain_verify_and_tamper(self):
        self.to_minted(self.wf)
        self.assertTrue(self.wf.ledger.verify_chain())
        other = RedemptionLedger(self.wf.ledger.path)
        other._entries[0]["payload"]["priority"] = 9
        self.assertFalse(other.verify_chain())

    def test_record_ids(self):
        self.to_minted(self.wf)
        ids = self.wf.ledger.record_ids("a1")
        self.assertEqual(len(ids), 3)

    def test_placeholders(self):
        self.to_minted(self.wf)
        with self.assertRaises(NotImplementedError):
            self.wf.push_modelscope("a1")
        with self.assertRaises(NotImplementedError):
            self.wf.push_gitee("a1")
        with self.assertRaises(NotImplementedError):
            self.wf.http_probe("https://example.com")

    def test_injected_probe(self):
        wf = FiveRingWorkflow(RedemptionLedger(
            os.path.join(self.tmp, "p.jsonl")), probe=lambda u: True)
        self.assertTrue(wf.http_probe("https://example.com"))


if __name__ == "__main__":
    unittest.main()
