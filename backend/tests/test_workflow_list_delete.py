"""List removal must not purge history or interfere with running equipment."""
from sqlalchemy import select, func
from test_ellipsometer_test_flow import database, session, client, receive, outputs
from test_workflow_runs_api import create, launch
from workflow_fixtures import command_for, NOW
from app.models import Schedule, Execution
from app.workflows.models import WorkflowDefinition, WorkflowVersion, WorkflowRun, MessageOutbox


def finish(session, run_id):
    for node in ['experiment','parse']:
        command=command_for(session,run_id,node)
        for kind in ['node.accepted','node.started']:
            receive(session,command,kind,NOW)
        receive(session,command,'node.completed',NOW,{'outputs':outputs(command)})
    session.commit()


def test_delete_closed_instance_is_scoped_idempotent_and_preserves_history(client,session):
    draft,other=create(client),create(client,'其他流程')
    run_id=launch(client,draft,'finished').json()['run_id'];finish(session,run_id)
    path=f"/api/v1/workflows/{draft['id']}/runs/{run_id}"
    assert client.delete(f"/api/v1/workflows/{other['id']}/runs/{run_id}").status_code==404
    assert client.delete(path).status_code==204
    assert client.delete(path).status_code==204
    assert client.get(f"/api/v1/workflows/{draft['id']}/runs").json()==[]
    assert client.get(path).status_code==404
    summary=next(row for row in client.get('/api/v1/workflows?summary=true').json() if row['id']==draft['id'])
    assert summary['run_count']==0
    assert session.get(WorkflowRun,run_id) is not None
    assert session.scalar(select(func.count()).select_from(MessageOutbox))==2
    assert launch(client,draft,'finished').status_code==404


def test_active_run_and_its_workflow_cannot_be_deleted(client,session):
    draft=create(client);run_id=launch(client,draft,'active').json()['run_id']
    assert client.delete(f"/api/v1/workflows/{draft['id']}/runs/{run_id}").status_code==409
    assert client.delete(f"/api/v1/workflows/{draft['id']}?revision=1").status_code==409
    assert client.get(f"/api/v1/workflows/{draft['id']}").status_code==200
    assert session.scalar(select(func.count()).select_from(MessageOutbox))==1


def test_delete_workflow_hides_children_and_prevents_stale_editor_actions(client,session):
    draft=create(client);run_id=launch(client,draft,'closed').json()['run_id'];finish(session,run_id)
    path=f"/api/v1/workflows/{draft['id']}"
    assert client.delete(path+'?revision=99').status_code==409
    assert client.delete(path+'?revision=1').status_code==204
    assert client.delete(path+'?revision=1').status_code==204
    assert client.get(path).status_code==404
    assert client.get(path+'/runs').status_code==404
    assert client.get(path+f'/runs/{run_id}').status_code==404
    assert not any(row['id']==draft['id'] for row in client.get('/api/v1/workflows').json())
    assert client.put(path,json={'revision':1,'graph':draft['graph']}).status_code==404
    assert client.post(path+'/publish',json={'revision':1}).status_code==404
    assert launch(client,draft,'after-delete').status_code==404
    assert session.get(WorkflowDefinition,draft['id']) is not None
    assert session.get(WorkflowRun,run_id) is not None
    assert session.scalar(select(func.count()).select_from(WorkflowVersion))==1


def test_published_empty_workflow_can_be_removed_but_bound_recurring_flow_is_protected(client,session):
    from app.workflows.definitions import DefinitionService
    first,second=create(client),create(client,'周期流程')
    client.post(f"/api/v1/workflows/{first['id']}/publish",json={'revision':1})
    assert client.delete(f"/api/v1/workflows/{first['id']}?revision=1").status_code==204
    service=DefinitionService(session);version=service.publish(second['id'],1)
    schedule=Schedule(name='周期调度',target='workflow/test',status='paused',next_run_at=NOW,
        base_interval_seconds=60,min_interval_seconds=10,max_interval_seconds=300,
        retry_delay_seconds=30,feedback_timeout_seconds=60,max_consecutive_failures=3)
    session.add(schedule);session.flush();service.bind(schedule.id,version.id);session.commit()
    response=client.delete(f"/api/v1/workflows/{second['id']}?revision=1")
    assert response.status_code==409
    assert '周期调度' in response.json()['detail']


def test_deleted_versions_cannot_be_bound_again(client,session):
    from app.workflows.definitions import DefinitionService
    from app.services.exceptions import NotFoundError
    import pytest
    draft=create(client);version=client.post(f"/api/v1/workflows/{draft['id']}/publish",json={'revision':1}).json()
    assert client.delete(f"/api/v1/workflows/{draft['id']}?revision=1").status_code==204
    schedule=Schedule(name='new',target='workflow/test',status='active',next_run_at=NOW,
        base_interval_seconds=60,min_interval_seconds=10,max_interval_seconds=300,
        retry_delay_seconds=30,feedback_timeout_seconds=60,max_consecutive_failures=3)
    session.add(schedule);session.flush()
    with pytest.raises(NotFoundError):DefinitionService(session).bind(schedule.id,version['id'])


def test_incomplete_nodes_block_deletion_even_when_run_has_failed(client,session):
    draft=create(client);run_id=launch(client,draft,'unfinished').json()['run_id']
    run=session.get(WorkflowRun,run_id);run.status='failed'
    execution=session.get(Execution,run_id);execution.status='failure'
    session.commit()
    summary=next(row for row in client.get('/api/v1/workflows?summary=true').json() if row['id']==draft['id'])
    assert summary['can_delete'] is False
    row=client.get(f"/api/v1/workflows/{draft['id']}/runs").json()[0]
    assert row['can_delete'] is False
    assert client.delete(f"/api/v1/workflows/{draft['id']}/runs/{run_id}").status_code==409
    assert client.delete(f"/api/v1/workflows/{draft['id']}?revision=1").status_code==409


def test_current_visibility_reservation_is_not_itself_a_deletion(session):
    from app.workflows.list_deletion import is_deleted
    from app.workflows.models import WorkflowListDeletion
    identity='00000000-0000-0000-0000-000000000001'
    assert is_deleted(session,'workflow',identity,current=True) is False
    row=session.get(WorkflowListDeletion,('workflow',identity))
    assert row is not None and row.deleted_at is None
    session.commit()
    assert is_deleted(session,'workflow',identity) is False
    row.deleted_at=NOW;session.commit()
    assert is_deleted(session,'workflow',identity,current=True) is True
    assert row.deleted_at==NOW


def test_parent_delete_locks_runtime_parents_before_runs(client,session,database):
    from sqlalchemy import event
    draft=create(client);run_id=launch(client,draft,'ordered-delete').json()['run_id'];finish(session,run_id)
    locked=[]
    def record(connection,statement,multiparams,params,options):
        if getattr(statement,'_for_update_arg',None) is not None:
            locked.extend(table.name for table in statement.get_final_froms() if hasattr(table,'name'))
    event.listen(database.engine,'before_execute',record)
    try:
        assert client.delete(f"/api/v1/workflows/{draft['id']}?revision=1").status_code==204
    finally:event.remove(database.engine,'before_execute',record)
    assert locked.index('schedules') < locked.index('executions') < locked.index('workflow_runs')
