"""Verifier Agent：答案校验（引用支撑 / 与原文矛盾 / 遗漏 / 格式），不通过打回重写。"""
from __future__ import annotations

import math
import re
from typing import Any

from app.harness.base import Answer, VerificationResult
from app.llm.client import ChatMessage, LLMClient
from app.utils.logging import get_logger
from app.integrations.pi_runtime import PiAgentRuntimeClient

logger = get_logger(__name__)
CITATION_PATTERN = re.compile(r"\[来源\s*(\d+)\]")

VERIFY_PROMPT = """你是答案校验助手。检查答案是否可靠，仅输出 JSON：
{{"passed": true/false, "score": 0.0-1.0, "issues": ["问题1", "问题2"]}}

检查项：
1. 每个关键结论是否有条款支撑（引用来源）
2. 是否与原文矛盾
3. 是否遗漏关键信息
4. 引用格式是否正确

参考条款：
{chunks}

答案：
{answer}

用户问题：{query}
"""


class VerifierAgent:
    def __init__(
        self, llm: LLMClient, pi_runtime: PiAgentRuntimeClient | None = None, timeout: float = 3.0,
    ) -> None:
        self.llm = llm
        self.pi_runtime = pi_runtime
        self.timeout = timeout

    async def verify(self, query: str, answer: Answer, chunks: list[dict[str, Any]]) -> VerificationResult:
        if not chunks:
            return VerificationResult(passed=False, score=0.0, issues=["无可核验的官方证据"])
        issues = self._citation_issues(answer, chunks)
        if issues:
            return VerificationResult(passed=False, score=0.0, issues=issues)
        chunks_text = "\n\n".join(f"[来源{i+1}] {c.get('content', '')}" for i, c in enumerate(chunks))
        try:
            prompt = VERIFY_PROMPT.format(chunks=chunks_text, answer=answer.content, query=query)
            data = None
            if self.pi_runtime is not None:
                data = await self.pi_runtime.run_json(
                    "verify", "你是严谨的答案校验助手。", prompt,
                    timeout_seconds=self.timeout,
                )
            if not self._valid_verdict(data):
                messages = [ChatMessage.system("你是严谨的答案校验助手。"), ChatMessage.user(prompt)]
                data = await self.llm.complete_json(messages, temperature=0.0)
            if not self._valid_verdict(data):
                raise ValueError("无效的校验结果")
            return VerificationResult.from_dict(data)
        except Exception as exc:  # noqa: BLE001
            logger.warning("答案校验 LLM 失败(%s)，使用启发式校验", exc)
            return self._heuristic(answer, chunks)

    @staticmethod
    def _valid_verdict(data: Any) -> bool:
        if not isinstance(data, dict) or type(data.get("passed")) is not bool:
            return False
        score = data.get("score")
        return type(score) in (int, float) and math.isfinite(score) and 0 <= score <= 1 and isinstance(data.get("issues"), list)

    @staticmethod
    def _citation_issues(answer: Answer, chunks: list[dict[str, Any]]) -> list[str]:
        issues = []
        if not answer.content.strip():
            issues.append("答案为空")
        numbers = {int(number) for number in CITATION_PATTERN.findall(answer.content)}
        if not numbers:
            issues.append("答案缺少正文引用编号")
        for number in numbers:
            if number < 1 or number > min(len(answer.citations), len(chunks)):
                issues.append(f"引用来源{number}不存在")
                continue
            citation = answer.citations[number - 1]
            chunk = chunks[number - 1]
            if (citation.doc_id != chunk.get("doc_id") or citation.chunk_index != chunk.get("chunk_index", 0)
                    or citation.dept_id != chunk.get("dept_id") or not citation.snippet
                    or citation.snippet not in chunk.get("content", "")):
                issues.append(f"引用来源{number}与原文不一致")
        return issues

    @staticmethod
    def _heuristic(answer: Answer, chunks: list[dict[str, Any]]) -> VerificationResult:
        # 原文拼接的离线降级可校验其字面来源，生成式回答仍需要语义校验。
        lines = answer.content.splitlines()
        if lines and lines[0] == "根据检索到的制度条款：" and len(lines) > 1:
            exact = [f"[来源{i}] {c.get('content', '')[:300]}" for i, c in enumerate(chunks[:3], 1)]
            if lines[1:] == "\n".join(exact).splitlines():
                return VerificationResult(passed=True, score=0.8, issues=[])
        return VerificationResult(passed=False, score=0.0, issues=["语义校验不可用，无法确认答案可靠性"])
