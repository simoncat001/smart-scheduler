"""Execute durable local analysis attempts without holding scheduling transactions."""
import asyncio
from dataclasses import dataclass
from datetime import timedelta
import json
import logging

from sqlalchemy import select, update

from app.assistant_runtime.errors import AssistantConfigurationError, AssistantGatewayError, AssistantOutputError
from app.assistant_runtime.model import ModelSettings
from app.models import Execution, utcnow
from app.services.assistant_model import AssistantModel
from app.workflows.analysis import analyze
from app.workflows.assistant_settings import effective_assistant_settings
from app.workflows.definitions import canonical_json
from app.workflows.engine import WorkflowEngine, validated_ports
from app.workflows.models import NodeAttempt, NodeRun, WorkflowRun


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Claim:
    run_id: str
    node_id: str
    attempt_id: str
    attempt: int
    payload: dict
    timeout_seconds: float


class AnalysisWorker:
    def __init__(self, database, settings):
        self.database = database
        self.settings = settings
        self.topic_prefix = getattr(getattr(settings, "kafka", None), "topic_prefix", "scheduler")
        self._stop = asyncio.Event()
        self._runner = None
        self._inference = None

    def start(self):
        if self._runner is None:
            self._stop = asyncio.Event()
            self._runner = asyncio.create_task(self._loop())

    async def stop(self):
        self._stop.set()
        if self._inference is not None:
            self._inference.cancel()
        if self._runner is not None:
            await self._runner
            self._runner = None

    @staticmethod
    def _attention(engine, run, node, attempt, now, message):
        node.status = attempt.status = "needs_attention"
        node.error = attempt.error = message
        if run.status == "running":
            run.status = "needs_attention"
        engine._sync_runtime(run, now)

    def _claim(self):
        # The descriptor is serialized by the engine, then verified again under the run lock.
        # No new queue/table is needed; external commands never match this adapter.
        with self.database.session() as session:
            candidates = list(session.execute(select(NodeRun.run_id, NodeRun.node_id).join(
                NodeAttempt, (NodeAttempt.node_run_id == NodeRun.id) & (NodeAttempt.attempt == NodeRun.attempt)
            ).join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id).where(
                NodeRun.status.in_(["queued", "running"]),
                WorkflowRun.status.in_(["running", "paused", "needs_attention", "failed"]),
                NodeAttempt.command_json.contains('"adapter_id":"inference_analysis"'),
            ).order_by(NodeAttempt.created_at, NodeAttempt.id)))
        for run_id, node_id in candidates:
            with self.database.session_factory.begin() as session:
                engine = WorkflowEngine(session, self.topic_prefix)
                run, graph, nodes = engine._locked(run_id)
                node = nodes[node_id]
                spec = next(item for item in graph.nodes if item.id == node_id)
                if spec.type != "inference_analysis" or node.status not in {"queued", "running"} or run.status in {"completed", "cancelled"}:
                    continue
                attempt = session.scalar(select(NodeAttempt).where(
                    NodeAttempt.node_run_id == node.id, NodeAttempt.attempt == node.attempt,
                ).with_for_update().execution_options(populate_existing=True))
                now = utcnow()
                deadline = attempt.delivery_deadline_at if node.status == "queued" else attempt.execution_deadline_at
                if deadline is not None and deadline <= now:
                    self._attention(engine, run, node, attempt, now, "推理分析等待或执行超时，请检查后重试")
                    continue
                if node.status != "queued" or run.status != "running":
                    continue
                # Respect schedule pause even when it raced the candidate query.
                if session.get(Execution, run_id).schedule.status != "active":
                    continue
                claimed = session.execute(update(NodeRun).where(
                    NodeRun.id == node.id, NodeRun.attempt == node.attempt, NodeRun.status == "queued",
                ).values(status="running"))
                if claimed.rowcount != 1:
                    continue
                attempt.status = "running"
                attempt.accepted_at = attempt.started_at = now
                attempt.execution_deadline_at = now + timedelta(seconds=spec.timeouts.execution_seconds)
                engine._sync_runtime(run, now)
                return _Claim(run_id, node_id, attempt.id, node.attempt,
                              json.loads(attempt.command_json)["payload"], spec.timeouts.execution_seconds)
        return None

    def _finish(self, claim, *, result=None, error=None):
        with self.database.session_factory.begin() as session:
            engine = WorkflowEngine(session, self.topic_prefix)
            run, graph, nodes = engine._locked(claim.run_id)
            node = nodes[claim.node_id]
            attempt = session.get(NodeAttempt, claim.attempt_id)
            now = utcnow()
            # Every manual retry gets a new attempt. A cancelled/expired owner cannot finish it.
            if (run.status in {"completed", "cancelled"} or node.status != "running" or
                    node.attempt != claim.attempt or attempt.status != "running"):
                return
            if attempt.execution_deadline_at <= now:
                error = "推理分析执行超时，请检查后重试"
            if error is not None:
                self._attention(engine, run, node, attempt, now, error)
                return
            spec = next(item for item in graph.nodes if item.id == node.node_id)
            try:
                outputs = validated_ports(spec.outputs, {"result": result})
            except (ValueError, TypeError):
                self._attention(engine, run, node, attempt, now, "推理分析结果不符合节点输出定义，请检查后重试")
                return
            node.outputs_json = attempt.outputs_json = canonical_json(outputs)
            node.status = attempt.status = "completed"
            node.error = attempt.error = None
            attempt.completed_at = now
            engine._advance_locked(run, graph, nodes, now)

    def _model(self, timeout):
        config = effective_assistant_settings(self.settings)
        if not config.base_url or not config.model:
            raise AssistantConfigurationError("请先在模型设置中配置推理分析使用的模型")
        return AssistantModel(ModelSettings(config.base_url, config.model, config.api_key,
                                            timeout_seconds=min(90.0, timeout)))

    async def run_once(self):
        claim = await asyncio.to_thread(self._claim)
        if claim is None:
            return False
        try:
            if self._stop.is_set():
                raise asyncio.CancelledError
            model = await asyncio.to_thread(self._model, claim.timeout_seconds)
            if self._stop.is_set():
                raise asyncio.CancelledError
            payload = claim.payload
            self._inference = asyncio.create_task(analyze(
                payload["inputs"], payload["execution_context"]["run_context"],
                payload["config"]["instruction"], model,
            ))
            result = await asyncio.wait_for(self._inference, timeout=claim.timeout_seconds)
        except asyncio.CancelledError:
            await asyncio.to_thread(self._finish, claim, error="推理分析服务已停止，请重试该节点")
            if not self._stop.is_set():
                raise
        except AssistantConfigurationError:
            await asyncio.to_thread(self._finish, claim, error="推理分析模型尚未配置，请在模型设置中配置后重试")
        except AssistantGatewayError:
            await asyncio.to_thread(self._finish, claim, error="推理分析模型调用失败，请检查模型服务后重试")
        except AssistantOutputError as error:
            # The model gateway and analysis validator expose fixed, safe diagnostic messages.
            await asyncio.to_thread(self._finish, claim, error=str(error))
        except (ValueError, TypeError, KeyError):
            await asyncio.to_thread(self._finish, claim, error="推理分析返回的数据或可视化描述无效，请检查后重试")
        except TimeoutError:
            await asyncio.to_thread(self._finish, claim, error="推理分析执行超时，请检查后重试")
        except Exception as error:
            logger.warning("Analysis attempt failed (%s)", type(error).__name__)
            await asyncio.to_thread(self._finish, claim, error="推理分析执行失败，请检查后重试")
        else:
            await asyncio.to_thread(self._finish, claim, result=result)
        finally:
            self._inference = None
        return True

    async def _loop(self):
        while not self._stop.is_set():
            try:
                if await self.run_once():
                    continue
            except Exception as error:
                logger.warning("Analysis worker poll failed (%s)", type(error).__name__)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=2)
            except TimeoutError:
                pass
