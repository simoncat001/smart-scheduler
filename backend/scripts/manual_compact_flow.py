"""Step through the real local Kafka scheduler with explicitly simulated executors."""

from datetime import UTC, datetime
import argparse
import json
import os
from pathlib import Path
import sys
import time
import urllib.request
from uuid import uuid4


LOCAL_DIR = Path.home() / '.local' / 'share' / 'smart_scheduler'
os.environ.setdefault('PYTHONPYCACHEPREFIX', str(LOCAL_DIR / 'cache' / 'python'))
os.environ.setdefault('MPLCONFIGDIR', str(LOCAL_DIR / 'cache' / 'matplotlib'))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import KafkaSettings
from app.workflows.compact import CompactCommand, CompactEvent
from app.workflows.kafka import KafkaTransport, consumer_config
from app.workflows.topics import TopicProvisioner


API = 'http://127.0.0.1:8002'
PREFIX = 'scheduler-test'
GATEWAYS = {'ellipsometer-manual-01': 'experiment.execute',
            'ellipsometer-parser-manual-01': 'data.parse'}
STATE_DIR = LOCAL_DIR / 'manual-compact-flow'


def api_json(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(API + path, data=data, headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def simulated_outputs(command):
    params = command.params
    identity = {'run_id': command.run_id, 'sample_id': params['sample_id'],
                'experiment_batch_id': params['experiment_batch_id'], 'instrument_code': 'ellipsometer',
                'metadata': {'simulated': True, 'source': 'manual_compact_flow'}}
    if command.operation == 'experiment.execute':
        return {'package': {**identity, 'artifact_ref': {'artifact_id': f'manual-{command.command_id}'}}}
    return {'result': {**identity, 'source_artifact_id': params['package']['artifact_ref']['artifact_id'],
                       'parsed_data': {'simulated': True, 'fixture_record_count': 2}}}


def wait_for_state(run_id, operation, expected):
    node_id = 'experiment' if operation == 'experiment.execute' else 'parse'
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        runtime = api_json(f'/api/v1/executions/{run_id}/workflow')
        node = next(item for item in runtime['nodes'] if item['node_id'] == node_id)
        if node['status'] == expected:
            print(f"调度端确认：{node_id}={expected}，运行={runtime['status']}", flush=True)
            return runtime
        if node['status'] in {'failed', 'cancelled', 'needs_attention'}:
            raise RuntimeError(f"调度端状态为 {node['status']}：{node.get('error')}")
        time.sleep(.25)
    raise RuntimeError('调度端未确认回执，请查看消息健康页和 DLQ')


def report_stages(command, transport, automatic):
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    path = STATE_DIR / f'{command.command_id}.json'
    state = json.loads(path.read_text()) if path.exists() else {'command': command.model_dump(mode='json'), 'events': {}, 'sent': []}
    if state['command'] != command.model_dump(mode='json'):
        raise ValueError('same command ID received with changed content')
    path.write_text(json.dumps(state, ensure_ascii=False, indent=2))
    if any(status in state['sent'] for status in ('completed', 'failed')):
        return 'already_done'
    labels = {'accepted': '已接收', 'started': '实际开始（模拟）',
              'collecting': '数据采集中（模拟）', 'completed': '采集完成并返回模拟结果'}
    for status in ('accepted', 'started', 'collecting', 'completed'):
        if status in state['sent']:
            continue
        if not automatic:
            choice = input(f"按回车上报 {status} / {labels[status]}；f=模拟失败，q=退出：").strip().lower()
            if choice == 'q':
                raise KeyboardInterrupt
            if choice == 'f':
                status = 'failed'
            elif choice:
                raise ValueError('请输入回车、f 或 q')
        if status == 'started' and datetime.now(UTC) >= command.expires_at:
            raise ValueError('命令启动有效期已过，请创建新的单次测试')
        event = state['events'].get(status)
        if event is None:
            event = {'version': 1, 'event_id': f'manual:{command.command_id}:{status}',
                     'command_id': command.command_id, 'gateway_id': command.gateway_id,
                     'status': status, 'occurred_at': datetime.now(UTC).isoformat()}
            if status == 'completed':
                event['outputs'] = simulated_outputs(command)
            elif status == 'failed':
                event['error'] = 'explicit manual simulated failure'
            CompactEvent.model_validate_json(json.dumps(event))
            state['events'][status] = event
            path.write_text(json.dumps(state, ensure_ascii=False, indent=2))
        transport.publish(f'{PREFIX}.events', command.run_id, json.dumps(event).encode())
        runtime = wait_for_state(command.run_id, command.operation, 'running' if status == 'started' else status)
        state['sent'].append(status)
        path.write_text(json.dumps(state, ensure_ascii=False, indent=2))
        if status == 'failed':
            return 'failed'
    return runtime['status']


def main():
    parser = argparse.ArgumentParser(description='真实 Kafka + 模拟执行端，按回车逐步上报；不调用设备')
    parser.add_argument('--start-run', action='store_true', help='通过本地 API 创建一次 manual ID 测试运行')
    parser.add_argument('--auto', action='store_true', help='自动发送模拟阶段，用于快速验证')
    args = parser.parse_args()
    from confluent_kafka import Consumer

    settings = KafkaSettings(topic_prefix=PREFIX, group_id='scheduler-test-manual-compact', auto_create_topics=True)
    topics = {f'{PREFIX}.commands.{gateway}' for gateway in GATEWAYS}
    TopicProvisioner(settings).ensure(topics | {f'{PREFIX}.events'})
    # Human pauses should not evict this simulated consumer between stage prompts.
    consumer = Consumer({**consumer_config(settings), 'max.poll.interval.ms': 3_600_000})
    transport = KafkaTransport(settings)
    consumer.subscribe(sorted(topics))
    target_run = None
    try:
        if args.start_run:
            started = api_json('/api/v1/test-flows/ellipsometer/runs', {
                'request_id': f'manual-{uuid4()}', 'experiment_gateway': 'ellipsometer-manual-01',
                'parser_gateway': 'ellipsometer-parser-manual-01'})
            target_run = started['run_id']
            print(f'创建模拟测试运行：{target_run}', flush=True)
        else:
            print('等待页面启动测试。两个节点的网关分别填写：\n'
                  '  ellipsometer-manual-01\n  ellipsometer-parser-manual-01', flush=True)
        print('本脚本只生成模拟结果，实验与解析各按4次回车。阶段开始前不要等待超过2分钟。', flush=True)
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError('Kafka command consumption failed')
            command = CompactCommand.model_validate_json(message.value())
            if (message.topic() != f'{PREFIX}.commands.{command.gateway_id}' or
                    GATEWAYS.get(command.gateway_id) != command.operation):
                raise ValueError('command does not belong to the manual simulated executor')
            if target_run is not None and command.run_id != target_run:
                consumer.commit(message=message, asynchronous=False)
                continue
            if command.type != 'execute':
                raise RuntimeError('取消测试请使用真实执行端的取消实现；此工具只验证正常流程和模拟失败')
            if datetime.now(UTC) >= command.expires_at:
                print(f'跳过已过期的模拟命令：{command.command_id}', flush=True)
                consumer.commit(message=message, asynchronous=False)
                continue
            target_run = target_run or command.run_id
            print(f'\n收到 {command.operation}\nrun_id={command.run_id}\ncommand_id={command.command_id}', flush=True)
            outcome = report_stages(command, transport, args.auto)
            committed = consumer.commit(message=message, asynchronous=False)
            if committed and any(item.error for item in committed):
                raise RuntimeError('Kafka offset commit failed')
            if outcome == 'already_done':
                if not args.start_run:
                    target_run = None
                continue
            if outcome == 'failed' or (command.operation == 'data.parse' and outcome != 'already_done'):
                print(f'\n测试结束：{outcome}\n状态接口：{API}/api/v1/executions/{command.run_id}/workflow', flush=True)
                return
    finally:
        consumer.close()
        transport.close()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\n已退出；模拟命令和回执记录保存在本地测试目录。')
