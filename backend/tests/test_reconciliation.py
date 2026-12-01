"""回执核对受理号契约：幂等派单、核对库中断恢复、失效令牌拒绝与结案唯一性。"""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import reconciliation
from app.dispatch_feature import (
    CloseRequest,
    Delivery,
    Lease,
    Receipt,
    acknowledge,
    claim,
    close_case,
    enqueue,
    get_case,
    get_case_events,
    jobs,
    list_cases,
    query_by_job,
    retry_acknowledgement,
)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                    "RECONCILIATION_DB": str(Path(temp) / "reconciliation.db"),
                },
            )
        )
        reconciliation.restore()
        self.addCleanup(reconciliation.restore)

    def _delivered(self, reference="J22", message="迟到的确认", worker="node-A"):
        """登记并办结一笔投递，返回 (投递ID, 原确认令牌)。"""
        delivery = enqueue(Delivery(reference=reference, message=message))
        lease = claim(Lease(worker=worker))
        self.assertEqual(lease["id"], delivery["id"])
        acknowledge(lease["id"], Receipt(token=lease["token"]))
        return lease["id"], lease["token"]

    def test_ack_returns_case_no_and_keeps_delivery_link(self):
        job_id, token = self._delivered(reference="J22", message="迟到的确认")
        result = acknowledge(job_id, Receipt(token=token))
        self.assertTrue(result["case_no"].startswith("RC-"))
        self.assertEqual(result["state"], "已完成")

        case = get_case(result["case_no"])
        self.assertEqual(case["status"], "待核对")
        # 受理号与原投递的确认内容保持关联。
        self.assertEqual(case["delivery_id"], job_id)
        self.assertEqual(case["reference"], "J22")
        self.assertEqual(case["message"], "迟到的确认")
        self.assertEqual(case["worker"], "node-A")

        # 同一确认重复回执只追加事件，不产生第二个受理号。
        again = acknowledge(job_id, Receipt(token=token))
        self.assertEqual(again["case_no"], result["case_no"])
        self.assertEqual(len(list_cases()), 1)
        events = get_case_events(result["case_no"])
        # _delivered 已回执一次，加上本测试内两次，共三条 ack 事件。
        self.assertEqual([e["source"] for e in events], ["ack", "ack", "ack"])
        self.assertTrue(all(e["accepted"] for e in events))

    def test_outage_does_not_lose_delivery_and_retry_converges_to_one_case(self):
        delivery = enqueue(Delivery(reference="J22", message="迟到的确认"))
        lease = claim(Lease(worker="node-A"))

        # 先让 J22 的回执入投递库，再模拟核对数据库中断。
        reconciliation.simulate_outage()
        with self.assertRaises(HTTPException) as error:
            acknowledge(lease["id"], Receipt(token=lease["token"]))
        self.assertEqual(error.exception.status_code, 503)

        # 已完成的投递不可丢；核对库暂无受理号。
        self.assertEqual(jobs()[0]["state"], "已完成")
        self.assertIsNone(reconciliation.get_case_by_delivery(delivery["id"]))

        # 中断期间原节点重试、核对岗查询都暂时失败，且不会凭空生成受理号。
        with self.assertRaises(HTTPException) as retry_error:
            retry_acknowledgement(lease["id"], Receipt(token=lease["token"]))
        self.assertEqual(retry_error.exception.status_code, 503)
        with self.assertRaises(HTTPException) as query_error:
            query_by_job(lease["id"])
        self.assertEqual(query_error.exception.status_code, 503)
        self.assertEqual(list_cases(), [])

        # 恢复后分别从原节点重试和核对岗查询，只能拿到同一个可办受理号。
        reconciliation.restore()
        retried = retry_acknowledgement(lease["id"], Receipt(token=lease["token"]))
        queried = query_by_job(lease["id"])
        self.assertEqual(retried["case_no"], queried["case_no"])
        self.assertEqual(len(list_cases()), 1)
        case_no = retried["case_no"]
        self.assertEqual(get_case(case_no)["status"], "待核对")
        self.assertEqual(jobs()[0]["state"], "已完成")

        sources = [e["source"] for e in get_case_events(case_no)]
        self.assertEqual(sources, ["retry", "query"])

    def test_close_uses_case_no_and_stale_token_cannot_add_conclusion(self):
        job_id, token = self._delivered()
        case_no = query_by_job(job_id)["case_no"]

        # 核对岗按回执核对受理号实际提交结案。
        closed = close_case(case_no, CloseRequest(token=token, conclusion="核对一致"))
        self.assertEqual(closed["status"], "已结案")
        self.assertEqual(closed["conclusion"], "核对一致")

        # 合法重复提交保持原结论，核对总共只有一个合法结论。
        repeated = close_case(case_no, CloseRequest(token=token, conclusion="另一个结论"))
        self.assertEqual(repeated["conclusion"], "核对一致")

        # 晚到的失效令牌：结案被拒并留痕，不生成另一项核对工作。
        with self.assertRaises(HTTPException) as close_error:
            close_case(case_no, CloseRequest(token="invalid-token", conclusion="不应写入"))
        self.assertEqual(close_error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as retry_error:
            retry_acknowledgement(job_id, Receipt(token="invalid-token"))
        self.assertEqual(retry_error.exception.status_code, 409)

        case = get_case(case_no)
        self.assertEqual(case["conclusion"], "核对一致")
        self.assertEqual(len(list_cases()), 1)

        events = get_case_events(case_no)
        rejected = [e for e in events if not e["accepted"]]
        self.assertEqual({e["source"] for e in rejected}, {"close", "retry"})
        accepted = [e for e in events if e["accepted"]]
        self.assertTrue(accepted)

    def test_lost_response_can_recover_case_no(self):
        # 接收回执成功但应答丢失：客户端没拿到受理号，事后可查回。
        job_id, token = self._delivered(reference="J23", message="应答丢失场景")
        recovered = query_by_job(job_id)
        self.assertTrue(recovered["case_no"].startswith("RC-"))
        retried = retry_acknowledgement(job_id, Receipt(token=token))
        self.assertEqual(retried["case_no"], recovered["case_no"])
        self.assertEqual(len(list_cases()), 1)
        # 查回的受理号仍关联原确认内容。
        self.assertEqual(get_case(recovered["case_no"])["reference"], "J23")

    def test_unknown_case_returns_404(self):
        with self.assertRaises(HTTPException) as missing:
            get_case("RC-999999")
        self.assertEqual(missing.exception.status_code, 404)
        with self.assertRaises(HTTPException) as missing_close:
            close_case("RC-999999", CloseRequest(token="x", conclusion="无"))
        self.assertEqual(missing_close.exception.status_code, 404)

    def test_each_delivery_gets_distinct_case_number(self):
        first_id, _ = self._delivered(reference="J24", message="第一笔")
        second_id, _ = self._delivered(reference="J25", message="第二笔")
        first = query_by_job(first_id)["case_no"]
        second = query_by_job(second_id)["case_no"]
        self.assertNotEqual(first, second)
        self.assertEqual(first, "RC-000001")
        self.assertEqual(second, "RC-000002")

    def test_full_j22_scenario_in_order(self):
        """按值班剧情顺序走一遍：入账 -> 中断 -> 恢复双路径 -> 结案 -> 失效补证。"""
        delivery = enqueue(Delivery(reference="J22", message="迟到的确认"))
        lease = claim(Lease(worker="node-A"))

        reconciliation.simulate_outage()
        with self.assertRaises(HTTPException):
            acknowledge(lease["id"], Receipt(token=lease["token"]))
        reconciliation.restore()

        from_node = retry_acknowledgement(
            lease["id"], Receipt(token=lease["token"])
        )
        from_desk = query_by_job(lease["id"])
        self.assertEqual(from_node["case_no"], from_desk["case_no"])

        closed = close_case(
            from_desk["case_no"],
            CloseRequest(token=lease["token"], conclusion="核对一致，结案"),
        )
        self.assertEqual(closed["status"], "已结案")

        with self.assertRaises(HTTPException):
            close_case(
                from_desk["case_no"],
                CloseRequest(token="stale-token", conclusion="晚到的补证"),
            )

        self.assertEqual(len(list_cases()), 1)
        only = list_cases()[0]
        self.assertEqual(only["case_no"], from_desk["case_no"])
        self.assertEqual(only["conclusion"], "核对一致，结案")
        self.assertEqual(delivery["id"], only["delivery_id"])
        self.assertEqual(jobs()[0]["state"], "已完成")
