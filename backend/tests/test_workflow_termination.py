from datetime import timedelta
import json
import time

from sqlalchemy import select,func
from test_ellipsometer_test_flow import database,session,client,receive,outputs
from test_workflow_runs_api import create,launch
from workflow_fixtures import NOW,command_for
from app.models import Execution
from app.workflows.models import WorkflowRun,NodeRun,NodeAttempt,MessageOutbox


def endpoint(draft,run_id):return f"/api/v1/workflows/{draft['id']}/runs/{run_id}"
def preview(client,draft,run_id):
    response=client.get(endpoint(draft,run_id)+'/termination-preview')
    assert response.status_code==200,response.text
    return response.json()
def terminate(client,draft,run_id,view,key='terminate',ack=False):
    return client.post(endpoint(draft,run_id)+'/terminate',json={'request_id':key,'confirmation_token':view['confirmation_token'],'acknowledge_dispatched':ack})


def test_pending_termination_is_scoped_idempotent_and_preserves_snapshots(client,session):
    draft=create(client);a=launch(client,draft,'a').json()['run_id'];b=launch(client,draft,'b').json()['run_id']
    before={row.id:row.command_json for row in session.scalars(select(NodeAttempt))}
    view=preview(client,draft,a)
    assert view['pending_command_count']==1 and view['requires_acknowledgement'] is False
    first=terminate(client,draft,a,view);assert first.status_code==200,first.text
    assert first.json()['pending_expired']==1 and first.json()['equipment_stop_confirmed'] is False
    assert terminate(client,draft,a,view).json()==first.json()
    assert [row['run_id'] for row in client.get(endpoint(draft,'').rstrip('/')).json()]==[b]
    session.expire_all()
    assert session.get(WorkflowRun,a).status=='cancelled'
    assert session.get(WorkflowRun,b).status=='running'
    assert session.get(Execution,a).status=='failure'
    assert {row.id:row.command_json for row in session.scalars(select(NodeAttempt))}==before
    statuses=list(session.scalars(select(MessageOutbox.status)))
    assert statuses.count('expired')==statuses.count('pending')==1


def test_sent_command_requires_explicit_ack_and_does_not_claim_device_stopped(client,session):
    draft=create(client);run_id=launch(client,draft,'sent').json()['run_id']
    row=session.scalar(select(MessageOutbox));row.status='sent';row.sent_at=NOW;session.commit()
    view=preview(client,draft,run_id)
    assert view['sent_command_count']==1 and view['requires_acknowledgement'] is True
    assert terminate(client,draft,run_id,view).status_code==400
    result=terminate(client,draft,run_id,view,ack=True)
    assert result.status_code==200,result.text
    assert result.json()['equipment_stop_confirmed'] is False
    assert result.json()['sent_command_count']==1
    session.expire_all();assert session.get(MessageOutbox,row.message_id).status=='sent'


def test_delivery_race_invalidates_preview_and_rejected_request_has_no_effect(client,session):
    draft=create(client);run_id=launch(client,draft,'race').json()['run_id'];view=preview(client,draft,run_id)
    row=session.scalar(select(MessageOutbox));row.status='publishing';row.lease_owner='publisher';row.attempts=1;session.commit()
    assert terminate(client,draft,run_id,view).status_code==409
    session.expire_all();assert session.get(WorkflowRun,run_id).status=='running'
    latest=preview(client,draft,run_id)
    assert latest['delivery_uncertain_count']==1 and latest['requires_acknowledgement'] is True
    assert terminate(client,draft,run_id,latest,ack=True).status_code==200


def test_prior_failed_delivery_is_uncertain_even_when_pending(client,session):
    draft=create(client);run_id=launch(client,draft,'ambiguous').json()['run_id']
    row=session.scalar(select(MessageOutbox));row.attempts=1;session.commit()
    view=preview(client,draft,run_id)
    assert view['pending_command_count']==1 and view['delivery_uncertain_count']==1
    assert view['requires_acknowledgement'] is True


def test_wrong_parent_and_conflicting_retries_are_rejected(client,session):
    a,b=create(client),create(client,'other');run_id=launch(client,a,'owned').json()['run_id']
    assert client.get(endpoint(b,run_id)+'/termination-preview').status_code==404
    view=preview(client,a,run_id)
    assert terminate(client,b,run_id,view).status_code==404
    assert terminate(client,a,run_id,view).status_code==200
    assert terminate(client,a,run_id,view,ack=True).status_code==409


def test_late_completion_cannot_release_downstream_after_termination(client,session):
    from app.workflows.schemas import EventDisposition
    draft=create(client);run_id=launch(client,draft,'late').json()['run_id'];command=command_for(session,run_id,'experiment')
    view=preview(client,draft,run_id);assert terminate(client,draft,run_id,view).status_code==200
    session.expire_all()
    assert receive(session,command,'node.completed',NOW,{'outputs':outputs(command)})==EventDisposition.IGNORED_STALE
    assert session.scalar(select(func.count()).select_from(MessageOutbox))==1


def test_timeout_monitor_expires_without_advancing_or_scheduling(database,client,session,monkeypatch):
    from app.workflows.monitor import WorkflowTimeoutMonitor
    from app.workflows.engine import WorkflowEngine
    draft=create(client);run_id=launch(client,draft,'timeout').json()['run_id']
    def forbidden(*args,**kwargs):raise AssertionError('timeout monitor must not dispatch experiments')
    monkeypatch.setattr(WorkflowEngine,'advance',forbidden);monkeypatch.setattr(WorkflowEngine,'tick_schedules',forbidden)
    monitor=WorkflowTimeoutMonitor(database,enabled=True,topic_prefix='test',poll_interval_seconds=.02,
        clock=lambda:__import__('datetime').datetime.now()+timedelta(days=1))
    try:
        monitor.start();deadline=time.monotonic()+3
        while time.monotonic()<deadline:
            session.expire_all()
            if session.get(WorkflowRun,run_id).status=='needs_attention':break
            time.sleep(.02)
        assert session.get(WorkflowRun,run_id).status=='needs_attention'
        assert monitor.health()['state']=='running'
    finally:monitor.stop()
    assert monitor.health()['state']=='stopped'
    session.expire_all();assert session.scalar(select(func.count()).select_from(MessageOutbox))==1


def test_closed_instance_uses_ordinary_delete_and_preserves_outcome(client, session):
    draft = create(client)
    run_id = launch(client, draft, 'closed').json()['run_id']
    session.get(WorkflowRun, run_id).status = 'completed'
    session.get(Execution, run_id).status = 'success'
    for node in session.scalars(select(NodeRun)):
        node.status = 'completed'
    session.commit()
    assert client.get(endpoint(draft, run_id) + '/termination-preview').status_code == 409
    session.expire_all()
    assert session.get(WorkflowRun, run_id).status == 'completed'


def test_monitor_recovers_from_database_error_and_hides_private_details(database, monkeypatch):
    from app.workflows.monitor import WorkflowTimeoutMonitor
    from app.workflows.engine import WorkflowEngine
    real = WorkflowEngine.expire
    calls = []
    def fail_once(self, now):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError('private-password@host')
        return real(self, now)
    monkeypatch.setattr(WorkflowEngine, 'expire', fail_once)
    monitor = WorkflowTimeoutMonitor(database, enabled=True, poll_interval_seconds=.1)
    try:
        monitor.start()
        deadline = time.monotonic() + 3
        while monitor.health()['state'] != 'error' and time.monotonic() < deadline:
            time.sleep(.005)
        assert 'private' not in json.dumps(monitor.health())
        while monitor.health()['state'] != 'running' and time.monotonic() < deadline:
            time.sleep(.01)
        assert monitor.health()['state'] == 'running' and len(calls) >= 2
    finally:
        monitor.stop()


def test_api_starts_monitor_when_dispatch_disabled_external_and_broker_offline(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from app.main import create_app
    from app.config import Settings
    from app.workflows import embedded, monitor
    from app.workflows.engine import WorkflowEngine
    from types import SimpleNamespace
    controller = SimpleNamespace(validate_database=lambda: None, start=lambda: None, stop=lambda: None,
        health=lambda: {'broker': {'status': 'offline'}, 'state': 'degraded'})
    monkeypatch.setattr(embedded, 'EmbeddedMessaging', lambda *a: controller)
    real_monitor = monitor.WorkflowTimeoutMonitor
    monkeypatch.setattr(monitor, 'WorkflowTimeoutMonitor', lambda db, **kw: real_monitor(db, **kw,
        poll_interval_seconds=.02, clock=lambda: __import__('datetime').datetime.now()+timedelta(days=1)))
    def forbidden(*args, **kwargs):
        raise AssertionError('must not automatically dispatch')
    monkeypatch.setattr(WorkflowEngine, 'tick_schedules', forbidden)
    settings = Settings(database_url=f"sqlite:///{tmp_path / 'app.db'}", messaging_enabled=True,
                        scheduler_enabled=False, scheduler_mode='external')
    app = create_app(settings)
    with TestClient(app) as client:
        draft = create(client)
        run_id = launch(client, draft, 'offline').json()['run_id']
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            view = client.get(endpoint(draft, run_id)).json()
            if view['status'] == 'needs_attention':
                break
            time.sleep(.02)
        assert view['status'] == 'needs_attention'
        health = client.get('/api/v1/messaging/health').json()
        assert health['timeout_monitor']['state'] == 'running'
        assert health['broker']['status'] == 'offline'
        assert health['outbox']['pending'] == 1
    assert app.state.timeout_monitor.health()['state'] == 'stopped'


def test_previously_expired_publish_attempt_still_requires_acknowledgement(client, session):
    draft = create(client)
    run_id = launch(client, draft, 'expired-ambiguous').json()['run_id']
    row = session.scalar(select(MessageOutbox))
    row.status, row.attempts = 'expired', 2
    session.commit()
    view = preview(client, draft, run_id)
    assert view['delivery_uncertain_count'] == 1
    assert view['requires_acknowledgement'] is True
    assert terminate(client, draft, run_id, view).status_code == 400


def test_late_publisher_completion_cannot_resurrect_expired_command(database, client, session):
    from app.workflows.messaging import OutboxPublisher
    draft = create(client)
    run_id = launch(client, draft, 'late-publisher').json()['run_id']
    row = session.scalar(select(MessageOutbox))
    identity = row.message_id
    row.status, row.attempts, row.lease_owner = 'publishing', 1, 'old-publisher'
    session.commit()
    view = preview(client, draft, run_id)
    assert terminate(client, draft, run_id, view, ack=True).status_code == 200
    publisher = OutboxPublisher(database.session_factory, object())
    assert publisher._finish(identity, 'old-publisher', 'sent', NOW) is False
    session.expire_all()
    assert session.get(MessageOutbox, identity).status == 'expired'
