"""0.1.22 (2026-11-22): every idle model hourly, gpt-6.2 effort, higher GPT tier is not a downgrade.

User: 「不能每个模型都是1h测一吗」「如果级别高其实就是没降智的」「6.2系列也都有问题」,
tier order 「astra>sol>terra>luna，然后还有6.2>6.1>6」.
"""
import hashlib

import pytest

from modeltrace.service import classify_sample, is_higher_tier
from tests.test_per_account_d2 import MockHostClient, MockProbeTransport, make_service

TERRA = 'gpt-6.1-terra'


def account(aid, models, cluster=None):
    return {'account_id': aid, 'name': f'fake-{aid}', 'platform': 'openai', 'type': 'oauth',
            'schedulable': True, 'models': list(models), 'cluster_id': cluster,
            'last_real_request_at': None, 'real_requests_10m': 0, 'paused_models': []}


def service(tmp_path, clock, monkeypatch, rows, model=TERRA):
    host = MockHostClient(rows)
    monkeypatch.setattr('modeltrace.service.HostClient', lambda *a, **kw: host)
    calibrations = [{'account_id': r['account_id'], 'model': model, 'reasoning_effort': 'xhigh',
                     'reference': 'offline-0122'} for r in rows]
    svc = make_service(tmp_path, clock, host_client=host, config_overrides={'auto_pause_calibrations': calibrations})
    svc._refresh_accounts(clock())
    return svc, host


def analysis(top, top_prob, target=TERRA, target_prob=0.006):
    return {'prediction': top, 'results': [{'model': top, 'probability': top_prob},
                                           {'model': target, 'probability': target_prob}],
            'calibration': {'queries': 1}}


@pytest.mark.parametrize('candidate,target,higher', [
    ('gpt-6.2-sol', 'gpt-6.1-terra', True),     # the 11-22 screenshot: higher version and variant
    ('gpt-6.2-sol', 'gpt-6.1-sol', True),       # higher version, same variant
    ('gpt-6.2-astra', 'gpt-6.2-sol', True),     # same version, astra > sol
    ('gpt-6.1-terra', 'gpt-6-luna', True),
    ('gpt-6.1-sol', 'gpt-6.2-sol', False),      # lower version
    ('gpt-6.2-sol', 'gpt-6.2-astra', False),    # lower variant
    ('gpt-6-astra', 'gpt-6.1-sol', False),      # mixed: lower version, higher variant -> old rule
    ('gpt-6.2-terra', 'gpt-6.1-sol', False),    # mixed: higher version, lower variant -> old rule
    ('gpt-6.2-sol', 'gpt-6.2-sol', False),
    ('gpt-5.6-sol', 'gpt-6-luna', False),
    ('gpt-5.4', 'gpt-5.6-luna', False),         # no variant: not comparable
    ('claude-opus-5', 'gpt-6-luna', False),
])
def test_tier_order(candidate, target, higher):
    assert is_higher_tier(candidate, target) is higher


def test_classify_higher_tier_is_never_a_difference_signal():
    assert classify_sample(analysis('gpt-6.2-sol', 0.90, target_prob=0.05), TERRA)['outcome'] == 'higher_tier'
    assert classify_sample(analysis('gpt-6.2-sol', 0.47), TERRA)['outcome'] == 'inconclusive'
    # A lower tier keeps the old rule.
    assert classify_sample(analysis('gpt-6-luna', 0.90, target_prob=0.05), TERRA)['outcome'] == 'difference_signal'
    # The target itself is unchanged.
    assert classify_sample(analysis(TERRA, 0.90, target_prob=0.90), TERRA)['outcome'] == 'compatible'


def test_account_higher_tier_concludes_match_without_pause(tmp_path, fake_clock, monkeypatch):
    svc, host = service(tmp_path, fake_clock, monkeypatch, [account(101, [TERRA])])
    monkeypatch.setattr('modeltrace.service.analyze_outputs', lambda *a: analysis('gpt-6.2-sol', 0.90, target_prob=0.05))
    svc.transport = MockProbeTransport()
    svc.enqueue_manual_account(101, model=TERRA)
    svc._run_account_job_safely(svc.db.claim_next_account(now=fake_clock()))
    latest = svc.db.get_account_latest_round(101)
    assert latest['status'] == 'match' and latest['message_code'] == 'higher_tier'
    assert latest['best_model'] == 'gpt-6.2-sol' and latest['target_probability'] is None
    assert len(svc.transport.calls) == 1 and host.pause_calls == []
    svc.db.close()


def test_account_weak_higher_tier_on_every_answer_is_match(tmp_path, fake_clock, monkeypatch):
    # The screenshot case: 6.1-terra keeps looking most like 6.2-sol at 47 % -> was "不确定 0.6%".
    svc, host = service(tmp_path, fake_clock, monkeypatch, [account(101, [TERRA])])
    monkeypatch.setattr('modeltrace.service.analyze_outputs', lambda *a: analysis('gpt-6.2-sol', 0.47))
    svc.transport = MockProbeTransport()
    svc.enqueue_manual_account(101, model=TERRA)
    svc._run_account_job_safely(svc.db.claim_next_account(now=fake_clock()))
    latest = svc.db.get_account_latest_round(101)
    assert len(svc.transport.calls) == 5
    assert latest['status'] == 'match' and latest['message_code'] == 'higher_tier'
    assert latest['target_probability'] is None and host.pause_calls == []
    svc.db.close()


def test_account_weak_mixed_answers_stay_uncertain(tmp_path, fake_clock, monkeypatch):
    svc, _ = service(tmp_path, fake_clock, monkeypatch, [account(101, [TERRA])])
    answers = iter([analysis('gpt-6.2-sol', 0.47)] * 4 + [analysis('gpt-6-luna', 0.45)])
    monkeypatch.setattr('modeltrace.service.analyze_outputs', lambda *a: next(answers))
    svc.transport = MockProbeTransport()
    svc.enqueue_manual_account(101, model=TERRA)
    svc._run_account_job_safely(svc.db.claim_next_account(now=fake_clock()))
    latest = svc.db.get_account_latest_round(101)
    assert latest['status'] == 'uncertain' and latest['message_code'] == 'low_or_competing_probability'
    svc.db.close()


def test_account_lower_tier_is_still_suspect(tmp_path, fake_clock, monkeypatch):
    svc, _ = service(tmp_path, fake_clock, monkeypatch, [account(101, [TERRA])])
    monkeypatch.setattr('modeltrace.service.analyze_outputs', lambda *a: analysis('gpt-6-luna', 0.90, target_prob=0.05))
    svc.transport = MockProbeTransport()
    svc.enqueue_manual_account(101, model=TERRA)
    svc._run_account_job_safely(svc.db.claim_next_account(now=fake_clock()))
    latest = svc.db.get_account_latest_round(101)
    assert latest['status'] == 'suspect' and latest['message_code'] == 'repeated_other_model'
    svc.db.close()


def test_idle_target_checks_every_model_once_an_hour(tmp_path, fake_clock, monkeypatch):
    models = ['gpt-6-astra', 'gpt-6-luna', 'gpt-6.1-sol', 'gpt-6.1-terra', 'gpt-6.2-astra', 'gpt-6.2-sol']
    fake_clock.value = 1700000000.0
    svc, _ = service(tmp_path, fake_clock, monkeypatch, [account(114, models)])
    t = fake_clock()
    runs = []
    for _ in range(12):
        t = svc._compute_idle_next_run(114, t)
        runs.append(t)
    gaps = {round(b - a, 6) for a, b in zip(runs, runs[1:])}
    assert gaps == {600.0}
    assert all(r > fake_clock() for r in runs) and runs[0] - fake_clock() <= 600
    # Rotation still walks all models, so one hour of slots covers each model once.
    seen = []
    for _ in range(len(models)):
        seen.append(svc._select_model_for_target(svc._get_target_and_members(114)[0]))
    assert sorted(seen) == sorted(models)
    svc.db.close()


def test_idle_single_model_keeps_the_old_hourly_slot(tmp_path, fake_clock, monkeypatch):
    fake_clock.value = 1700000000.0
    svc, _ = service(tmp_path, fake_clock, monkeypatch, [account(7, [TERRA])])
    offset = int(hashlib.sha256(b'7').hexdigest(), 16) % 3600
    expected = (int(fake_clock()) // 3600) * 3600 + offset
    if expected <= fake_clock():
        expected += 3600
    assert svc._compute_idle_next_run(7, fake_clock()) == pytest.approx(expected)
    svc.db.close()


def test_gpt62_models_use_common_xhigh_default(tmp_path, fake_clock, monkeypatch):
    svc, _ = service(tmp_path, fake_clock, monkeypatch, [account(1, ['gpt-6.2-sol', 'gpt-6.2-astra'])], model='gpt-6.2-sol')
    assert svc.config.reasoning_effort_for('gpt-6.2-sol') == 'xhigh'
    assert svc.config.reasoning_effort_for('gpt-6.2-astra') == 'xhigh'
    assert svc.config.reasoning_effort_for('gpt-6.1-terra') == 'xhigh'
    svc.db.close()
