import argparse
import ast
import asyncio
import importlib.util
import json
import sqlite3
import sys
import tempfile
from collections import OrderedDict, deque
from enum import Enum
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

from engine import (
    SYSTEM,
    Ledger,
    ValidationError,
    build_system_prompt,
    clean,
    describe_mood,
    validate,
)

# 1. Core validation, scoping, atomic settle, duplicate scoring, PAD decay, redaction
rows = [
    dict(m='m1', platform='qq', user_id='123', session='s1', _scope='group', _chat_type='group', user_text='这个整理做得真细'),
    dict(m='m2', platform='qq', user_id='123', session='s2', _scope='private', _chat_type='private', user_text='我常用 Obsidian'),
]
u = dict(
    platform='qq',
    user_id='123',
    delta=1,
    evidence=['m1'],
    notes=[dict(session='s2', profile='偏好 Obsidian', recent='在聊笔记', evidence=['m2'])],
)
result = dict(pad=dict(p=0.4, a=0.2, d=0), users=[u])
v = validate(json.dumps(result), rows)

with tempfile.TemporaryDirectory() as d:
    db = Ledger(Path(d) / 'test.db')
    owner = ('qq', '123')
    assert db.score(owner) == 50 and db.apply('batch1', rows, v, now=50000)
    assert not db.apply('batch1', rows, v, now=50000) and db.apply('batch2', rows, v, now=50001)
    assert db.score(owner) == 51 and db.note(owner, 'group') == ('偏好 Obsidian', '在聊笔记') and db.note(owner, 'private')[1] == '在聊笔记'
    assert abs(db.mood(60801)[0] - 0.0875) < 0.0001
    # Recent expiry check
    assert db.note(owner, 'private', recent_expire_days=14, now=50000 + 15 * 86400) == ('偏好 Obsidian', None)
    assert db.note(owner, 'private', recent_expire_days=0, now=50000 + 365 * 86400) == ('偏好 Obsidian', '在聊笔记')
    db.db.close()

# Cross-session evidence must still be strictly rejected
u_bad = json.loads(json.dumps(result))
u_bad['users'][0]['notes'][0]['evidence'] = ['m1']
try:
    validate(json.dumps(u_bad), rows)
except ValidationError as exc:
    assert exc.code == 'foreign_evidence'
else:
    raise AssertionError('cross-session evidence accepted')

assert 'EXAMPLESECRET' not in clean('password: EXAMPLESECRET', 500)
print('PASS: validation, group/private scoping, atomic settle, duplicate scoring, PAD decay, redaction, recent expiry')

# 2. Locked score, profile pagination, unchanged historical score, mood and notes
with tempfile.TemporaryDirectory() as d:
    db = Ledger(Path(d) / 'test.db', full_score_uid='123')
    owner = ('qq', '123')
    assert db.score(owner) == 100 and db.score(('qq', '124')) == 50
    with db.db:
        db.db.execute('INSERT INTO users(platform, uid, score) VALUES (?,?,?)', (*owner, 61))
    negative = json.loads(json.dumps(v))
    negative['users'][0]['delta'] = -1
    assert db.apply('locked', rows, negative, now=50000)
    assert db.score(owner) == 100 and db.profiles_page()[1][0]['score'] == 100
    assert db.profiles_page()[1][0]['locked'] is True
    assert db.note(owner, 'private')[1] == '在聊笔记' and db.mood(50000)[0] > 0
    assert db.db.execute('SELECT score FROM users').fetchone()[0] == 61
    assert db.db.execute('SELECT COUNT(*) FROM scoring').fetchone()[0] == 0
    db.db.close()
print('PASS: locked score, profile pagination, unchanged historical score, mood and notes')

# 3. Perspective examples, neutral-score profile creation, no overwrite from recent-only note
example = json.loads(SYSTEM.split('）：', 1)[1])
sample = [
    dict(m='m1', platform='qq', user_id='123', session='s1', _scope='scope', _chat_type='group', user_text='以后请在原会话回'),
    dict(m='m2', platform='qq', user_id='456', session='s1', _scope='scope', _chat_type='group', user_text='你还记得恐龙鱼吗'),
]
with tempfile.TemporaryDirectory() as d:
    db = Ledger(Path(d) / 'test.db')
    assert db.apply('new', sample, validate(json.dumps(example), sample), now=50000)
    assert db.note(('qq', '123'), 'scope') == ('偏好我在原会话回复', '让我在原会话回复')
    assert db.note(('qq', '456'), 'scope') == (None, '问我还记不记得恐龙鱼')
    assert db.score(('qq', '123')) == 50
    example['users'][0]['notes'][0].update(profile=None, recent='喊我出来')
    assert db.apply('later', sample, validate(json.dumps(example), sample), now=50001)
    assert db.note(('qq', '123'), 'scope') == ('偏好我在原会话回复', '喊我出来')
    db.db.close()
print('PASS: perspective examples, neutral-score profile creation, and no overwrite from recent-only note')

# 4. Resilient parsing: code fences, <think> blocks, omitted unchanged users, note clamping
fenced_raw = '<think>思考一下</think>\n```json\n' + json.dumps({
    'pad': {'p': 0.2, 'a': 0.1, 'd': 0.0},
    'users': [
        {
            'platform': 'qq',
            'user_id': '123',
            'notes': [
                {
                    'session': 's1',
                    'profile': '  ' + '喜欢写代码' * 15 + '  ',  # > 50 chars + whitespace
                    'recent': '刚刚聊了一个非常非常长的话题超过二十个字了',  # > 20 chars
                    'evidence': ['m1'],
                }
            ],
        }
        # user 456 intentionally omitted (unchanged)
    ],
}, ensure_ascii=False) + '\n```'
parsed = validate(fenced_raw, sample)
assert len(parsed['users']) == 1
assert len(parsed['users'][0]['notes'][0]['profile']) == 50
assert len(parsed['users'][0]['notes'][0]['recent']) == 20
print('PASS: resilient fence/<think> parsing, omitted unchanged users, and note clamping')

# 5. Legacy v0.4.7 database migration + partial opt-out + WebUI queries & admin mutations
with tempfile.TemporaryDirectory() as d:
    legacy_path = Path(d) / 'legacy.sqlite3'
    raw_db = sqlite3.connect(legacy_path)
    raw_db.executescript('''
        CREATE TABLE users(platform TEXT, uid TEXT, score INTEGER NOT NULL CHECK(score BETWEEN 0 AND 100), PRIMARY KEY(platform,uid));
        CREATE TABLE notes(platform TEXT, uid TEXT, scope TEXT, profile TEXT, recent TEXT, PRIMARY KEY(platform,uid,scope));
        CREATE TABLE mood(id INTEGER PRIMARY KEY CHECK(id=1),p REAL,a REAL,d REAL,t REAL);
        CREATE TABLE optout(platform TEXT,uid TEXT,PRIMARY KEY(platform,uid));
        CREATE TABLE batches(id TEXT PRIMARY KEY,t REAL);
        CREATE TABLE scoring(platform TEXT,uid TEXT,day TEXT,sig TEXT,points INTEGER,PRIMARY KEY(platform,uid,day,sig));
        INSERT INTO users VALUES ('qq', '999', 72);
        INSERT INTO notes VALUES ('qq', '888', 'oldscope', '旧画像', '旧近况');
        INSERT INTO optout VALUES ('qq', '777');
    ''')
    raw_db.commit()
    raw_db.close()

    db = Ledger(legacy_path)
    assert db.is_opted_out(('qq', '777'))
    assert db.score(('qq', '999')) == 72
    assert db.note(('qq', '888'), 'oldscope') == ('旧画像', '旧近况')

    # Users page includes score-only user 999 AND note-only user 888!
    u_total, u_rows = db.users_page(page=1, size=20, sort='score_desc')
    assert u_total == 2 and u_rows[0]['uid'] == '999' and u_rows[0]['note_count'] == 0
    assert u_rows[1]['uid'] == '888' and u_rows[1]['note_count'] == 1

    # Partial opt-out: skipping user 123 should still settle user 456!
    ex = json.loads(SYSTEM.split('）：', 1)[1])
    assert db.apply('partial', sample, validate(json.dumps(ex), sample), now=60000, skip_users={('qq', '123')})
    assert db.note(('qq', '123'), 'scope') == (None, None)
    assert db.note(('qq', '456'), 'scope') == (None, '问我还记不记得恐龙鱼')

    # Search, chat_type filter, update_note, delete_note, set_score, reset_mood, export
    cnt, filtered = db.profiles_page(q='恐龙鱼')
    assert cnt == 1 and filtered[0]['uid'] == '456'
    db.update_note('qq', '456', 'scope', '新画像', '新近况', now=60010)
    assert db.note(('qq', '456'), 'scope') == ('新画像', '新近况')
    assert db.set_score('qq', '456', 85, now=60010) == (85, False)
    assert db.score(('qq', '456')) == 85
    assert db.delete_note('qq', '456', 'scope') is True
    assert db.note(('qq', '456'), 'scope') == (None, None)
    reset_info = db.reset_mood(now=60020)
    assert reset_info['values'] == [0.0, 0.0, 0.0] and reset_info['label'] == '平稳中性'
    exported = db.export_all(now=60020)
    assert exported['stats']['optout'] == 1 and len(exported['users']) >= 2
    assert '当前对话角色' in SYSTEM and 'bot_reply 的发言者' in SYSTEM
    assert '小鲸鱼' in build_system_prompt('小鲸鱼')
    assert describe_mood(0.5, 0.3, 0.2) == '兴奋活跃'
    db.db.close()
print('PASS: legacy v0.4.7 migration, partial opt-out, users_page, search/filter, admin mutations, export')

with tempfile.TemporaryDirectory() as d:
    path=Path(d)/'legacy.db'
    db=Ledger(path)
    with db.db:
        db.db.executemany('INSERT INTO notes VALUES (?,?,?,?,?,?,?,?)',[
            ('qq','123','g1','旧画像','旧近况',100,100,'group'),
            ('qq','123','g2','新画像',None,120,0,'group'),
            ('qq','123','dm',None,'私聊新近况',110,110,'private'),
        ])
    db.db.close()
    db=Ledger(path)
    for scope in ('g1','g2','dm','new-group'):
        assert db.note(('qq','123'),scope)==('新画像','私聊新近况')
    assert db.note(('other','123'),'dm')==(None,None)
    assert db.profiles_page()[0]==1 and len(db.export_all()['notes'])==1
    assert db.profiles_page()[1][0]['recent_updated_at']==110
    assert db.apply('cross',rows,v,now=50000)
    assert db.note(('qq','123'),'g2')==('偏好 Obsidian','在聊笔记')
    assert db.profiles_page()[0]==1
    db.db.close()
    db=Ledger(path)
    db.opt_out(('qq','123'))
    assert db.profiles_page()[0]==0
    db.db.close()
print('PASS: legacy deduplication, group/private sharing, export and opt-out')

# 7. Persistent, independent locks and the settings override.
with tempfile.TemporaryDirectory() as d:
    path = Path(d) / 'locks.db'
    owner, other = ('qq', '123'), ('other', '123')
    db = Ledger(path)
    db.set_score(*owner, 73)
    db.update_note(*owner, 'user', '手工画像', '旧近况')
    db.set_lock(owner, 'score', True)
    db.set_lock(owner, 'profile', True)
    assert db.apply('locked', rows, v, now=50000)
    assert db.score(owner) == 73 and db.note(owner, 'user') == ('手工画像', '在聊笔记')
    assert db.set_score(*owner, 99) == (73, True)
    assert db.update_note(*owner, 'user', '试图改写', '新近况')['profile'] == '手工画像'
    assert not db.delete_note(*owner, 'user')
    assert not db.score_locked(other) and not db.profile_locked(other)
    for item in (db.profiles_page()[1][0], db.users_page()[1][0], db.export_all()['notes'][0]):
        assert item['locked'] and item['profile_locked'] and item['score'] == 73
    db.db.close()
    db = Ledger(path, full_score_uid='123', fixed_profile_uid='123', fixed_profile='配置画像')
    assert db.note(owner, 'user')[0] == '手工画像' and db.score(owner) == 73
    db.set_lock(owner, 'score', False)
    assert db.apply('score-only', rows, v, now=50001)
    assert db.score(owner) == 74 and db.note(owner, 'user')[0] == '手工画像'
    db.set_lock(owner, 'profile', False)
    assert db.apply('unlocked', rows, v, now=50002)
    assert db.note(owner, 'user')[0] == '偏好 Obsidian'
    assert db.score(other) == 100 and db.note(other, 'user')[0] == '配置画像'
    db.set_lock(other, 'score', False)
    db.set_lock(other, 'profile', False)
    assert db.score(other) == 50 and db.note(other, 'user')[0] == '配置画像'
    db.opt_out(owner)
    assert db.note(owner, 'user') == (None, None) and db.score(owner) == 50
    assert db.lock_overrides(owner) == (None, None)
    try:
        db.set_lock(owner, 'score', True)
    except ValueError:
        pass
    else:
        raise AssertionError('opt-out allowed lock')
    db.db.close()
print('PASS: independent locks, configuration overrides, persistence, opt-out')

with tempfile.TemporaryDirectory() as d:
    db = Ledger(Path(d) / 'repeat.db')
    owner = ('qq', '123')
    db.set_score(*owner, 61)
    db.update_note(*owner, 'user', '历史画像', None)
    db.full_score_uid = db.fixed_profile_uid = '123'
    db.fixed_profile = '配置画像'
    db.set_lock(owner, 'score', True)
    db.set_lock(owner, 'profile', True)
    assert db.lock_overrides(owner) == (None, None)
    assert db.score(owner) == 100 and db.note(owner, 'user')[0] == '配置画像'
    assert db.db.execute('SELECT score FROM users').fetchone()[0] == 61
    assert db.db.execute('SELECT profile FROM notes').fetchone()[0] == '历史画像'
    db.set_lock(owner, 'score', False)
    assert db.score(owner) == 61
    db.opt_out(owner)
    try:
        db.update_note(*owner, 'user', '资料', None)
    except ValueError:
        pass
    else:
        raise AssertionError('opt-out note write allowed')
    assert db.db.execute('SELECT COUNT(*) FROM notes').fetchone()[0] == 0
    db.db.close()
print('PASS: repeated lock is idempotent, historical score survives unlock, opted-out write blocked')

with tempfile.TemporaryDirectory() as d:
    path = Path(d) / 'manual-mood.db'
    db = Ledger(path)
    assert db.set_mood(1, -1, .4, now=100)['values'] == [1, -1, .4]
    for bad in (True, None, '.5', float('nan'), float('inf'), 1.001, -(10**1000)):
        try:
            db.set_mood(0, bad, 0, now=101)
        except ValueError:
            pass
        else:
            raise AssertionError('invalid PAD accepted')
    assert db.mood(10900) == (.5, -.5, .2)
    db.db.close()
    db = Ledger(path)
    assert db.mood(10900) == (.5, -.5, .2)
    assert db.apply('after-manual', rows, v, now=10900)
    assert db.mood(10900) != (.5, -.5, .2)
    assert db.reset_mood(now=10901)['values'] == [0, 0, 0]
    db.db.close()
print('PASS: manual PAD validation, persistence, decay, later settlement and reset')

# 8. Regression tests: search accuracy, users_page note search, stats parity, chat_type & uid sort
with tempfile.TemporaryDirectory() as d:
    db = Ledger(Path(d) / 'regress.db', fixed_profile_uid='200', fixed_profile='固定档案用户')
    assert db.apply('b1', rows, v, now=70000)
    db.set_score('qq', '200', 88, now=70001)
    # Searching 'user' or 'u' must not match unrelated records
    assert db.profiles_page(q='user')[0] == 0
    assert db.profiles_page(q='Obsidian')[0] == 1
    # users_page also searches profile & recent
    assert db.users_page(q='Obsidian')[0] == 1
    assert db.users_page(q='固定档案')[0] == 1
    # stats matches profiles_page & users_page (including fixed_profile-only user 200)
    st = db.stats()
    assert st['notes'] == db.profiles_page()[0] == 2
    assert st['users'] == db.users_page()[0] == 2
    # apply records latest evidence chat_type
    p_rows = db.profiles_page(q='123')[1]
    assert p_rows[0]['chat_type'] == 'private'
    # uid sort orders by uid
    uid_sorted = [r['uid'] for r in db.profiles_page(sort='uid')[1]]
    assert uid_sorted == ['123', '200']
    db.db.close()
print('PASS: search precision, users_page profile search, stats parity, chat_type & uid sort')

with tempfile.TemporaryDirectory() as d:
    path = Path(d) / 'overlay.db'
    owner = ('qq', '123')
    db = Ledger(path)
    db.update_note(*owner, 'user', '原始画像', '原始近况')
    db.db.close()
    db = Ledger(path, fixed_profile_uid='123', fixed_profile='配置画像')
    assert db.update_note(*owner, 'user', '不应覆盖', '后台近况')['profile'] == '配置画像'
    mixed = dict(pad=result['pad'], users=[dict(u, notes=[
        dict(session='s1',profile=None,recent='群里聊笔记',evidence=['m1']),
        dict(session='s2',profile='未采纳的画像',recent=None,evidence=['m2']),
    ])])
    assert db.apply('mixed', rows, validate(json.dumps(mixed),rows),now=70002)
    assert db.profiles_page()[1][0]['chat_type'] == 'group'
    db.db.close()
    db = Ledger(path)
    assert db.note(owner, 'user') == ('原始画像', '群里聊笔记')
    db.db.close()
print('PASS: profile override stays separate from stored profile; source reflects accepted notes')

with tempfile.TemporaryDirectory() as d:
    path = Path(d) / 'remarks.db'
    owner, other = ('qq', '123'), ('other', '123')
    db = Ledger(path)
    db.update_note(*owner, 'user', '原画像', '原近况')
    db.set_lock(owner, 'profile', True)
    db.set_score(*other, 70)
    assert db.set_remark(owner, '  昵称 Alpha  ') == '昵称 Alpha'
    assert db.profiles_page(q='alpha')[1][0]['remark'] == '昵称 Alpha'
    assert db.users_page(q='昵称')[0] == 1
    assert db.users_page(platform='other')[1][0]['remark'] is None
    assert db.note(owner, 'user') == ('原画像', '原近况')
    for bad in (None, 'x'*51, '两\n行'):
        try:
            db.set_remark(owner, bad)
        except ValueError:
            pass
        else:
            raise AssertionError('invalid remark accepted')
    db.db.close()
    db = Ledger(path)
    assert db.users_page(q='昵称')[0] == 1
    assert db.set_remark(owner, '') == '' and db.users_page(q='昵称')[0] == 0
    db.set_remark(owner, '再次备注')
    db.opt_out(owner)
    assert db.db.execute('SELECT COUNT(*) FROM user_remarks').fetchone()[0] == 0
    try:
        db.set_remark(owner, '不应恢复')
    except LookupError:
        pass
    else:
        raise AssertionError('remark accepted for opted-out account')
    db.db.close()
print('PASS: remarks, search, account isolation, persistence, removal and opt-out')


# Load the real plugin with small host stubs so the hook regression runs without AstrBot.
def check_message_hooks():
    class ResultKind(Enum):
        LLM_RESULT = 'llm_result'
        STREAMING_FINISH = 'streaming_finish'

    def decorator(*args, **kwargs):
        return lambda handler: handler

    class Plain:
        def __init__(self, text):
            self.text = text

    class TextPart:
        def __init__(self, text):
            self.type = 'text'
            self.text = text
            self._no_save = False

        def mark_as_temp(self):
            self._no_save = True
            return self

    host_modules = {
        'astrbot.api': dict(logger=SimpleNamespace()),
        'astrbot.api.agents': dict(TextPart=TextPart),
        'astrbot.api.event': dict(AstrMessageEvent=object, filter=SimpleNamespace(
            after_message_sent=decorator, on_decorating_result=decorator,
            on_llm_request=decorator, command=decorator, permission_type=decorator,
            PermissionType=SimpleNamespace(ADMIN='admin'),
        )),
        'astrbot.api.star': dict(Context=object, Star=object, StarTools=object),
        'astrbot.api.web': dict(json_response=None, request=None),
        'astrbot.core.message.components': dict(Plain=Plain),
        'astrbot.core.message.message_event_result': dict(ResultContentType=ResultKind),
        'astrbot.core.workspace': dict(API_KEY_USERNAME_PREFIX='api_key:'),
    }
    for key, attrs in host_modules.items():
        module = ModuleType(key)
        vars(module).update(attrs)
        host_modules[key] = module
    host_modules['_pad_smoke.engine'] = sys.modules['engine']
    plugin_root = Path(__file__).resolve().parent
    spec = importlib.util.spec_from_file_location('_pad_smoke.main', plugin_root / 'main.py')
    plugin_module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, host_modules):
        spec.loader.exec_module(plugin_module)

    def event_for(chat_type, uid, text, kind, extras=None):
        return SimpleNamespace(
            _has_send_oper=True, get_extra=(extras or {}).get,
            get_result=lambda: SimpleNamespace(result_content_type=kind, get_plain_text=lambda: '已回复'),
            get_message_type=lambda: SimpleNamespace(value=chat_type),
            get_platform_id=lambda: 'qq', get_sender_id=lambda: uid,
            get_self_id=lambda: 'bot', get_messages=lambda: [Plain(text)],
            unified_msg_origin=f'qq:{chat_type}:123', message_obj=SimpleNamespace(message_id=f'{uid}:{kind.value}'),
        )

    async def run(plugin):
        for source in ('cron', 'background_task', 'plugin'):
            for chat_type in ('GroupMessage', 'FriendMessage'):
                for kind in ResultKind:
                    event = event_for(chat_type, '123', '<system_reminder>任务</system_reminder>', kind)
                    event.event_kind = 'agent_wakeup'
                    event.source = source
                    req = SimpleNamespace(system_prompt='原始提示词', extra_user_content_parts=[])
                    await plugin.collect_reply(event)
                    await plugin.collect_stream_end(event)
                    await plugin.inject(event, req)
                    assert not plugin.queue and not plugin.seen and not plugin.wake.is_set()
                    assert req.system_prompt == '原始提示词'
                    assert req.extra_user_content_parts == []

        failed_stream = event_for('GroupMessage', '123', '正常提问', ResultKind.STREAMING_FINISH,
                                  {'_third_party_runner_error': True})
        await plugin.collect_stream_end(failed_stream)
        assert not plugin.queue and not plugin.seen and not plugin.wake.is_set()

        # Legacy messages have no event_kind. Also test an ordinary newer event
        # containing the same literal tag; filtering is by kind, not text.
        for chat_type, kind, uid in (
            ('FriendMessage', ResultKind.LLM_RESULT, '123'),
            ('GroupMessage', ResultKind.STREAMING_FINISH, '456'),
        ):
            event = event_for(chat_type, uid, '<system_reminder>用户原文</system_reminder>', kind)
            if uid == '456':
                event.event_kind = 'message'
            req = SimpleNamespace(system_prompt='原始提示词', extra_user_content_parts=[])
            await plugin.collect_reply(event)
            await plugin.collect_stream_end(event)
            await plugin.inject(event, req)
            await plugin.inject(event, req)  # Re-entry should replace rather than duplicate.
            assert plugin.queue[-1]['user_id'] == uid
            assert req.system_prompt == '原始提示词'
            assert len(req.extra_user_content_parts) == 1
            injected = req.extra_user_content_parts[0]
            assert isinstance(injected, TextPart) and injected._no_save is True
            assert '互动参考数据' in injected.text and '既有画像' in injected.text

        # Legacy request objects without extra_user_content_parts fall back to system_prompt.
        legacy_event = event_for('GroupMessage', '456', '旧接口兼容', ResultKind.LLM_RESULT)
        legacy_req = SimpleNamespace(system_prompt='原始提示词')
        await plugin.inject(legacy_event, legacy_req)
        assert '互动参考数据' in legacy_req.system_prompt and '既有画像' in legacy_req.system_prompt
        assert len(plugin.queue) == len(plugin.seen) == 2

    with tempfile.TemporaryDirectory() as d:
        db = Ledger(Path(d) / 'hooks.db')
        try:
            for uid in ('123', '456'):
                db.set_score('qq', uid, 73)
                db.update_note('qq', uid, 'user', '既有画像', None)
            plugin = plugin_module.PadLedger.__new__(plugin_module.PadLedger)
            plugin.active, plugin.shadow, plugin.db, plugin.allow_private = True, False, db, True
            plugin.cfg, plugin.recent_expire_days = {'inject_context': True}, 14
            plugin.queue, plugin.seen, plugin.wake = deque(maxlen=200), OrderedDict(), asyncio.Event()
            asyncio.run(run(plugin))
        finally:
            db.db.close()
    print('PASS: wakeup collection/injection exclusion and ordinary legacy/new event controls')


def check_view_metadata(astrbot_source):
    import yaml
    from pydantic import BaseModel, ConfigDict, Field, model_validator

    # Execute the upstream model verbatim, without importing and initializing the host.
    source = astrbot_source / 'astrbot/core/message/interactive_ui.py'
    model_tree = ast.parse(source.read_text(encoding='utf-8'))
    view_spec = next(node for node in model_tree.body if isinstance(node, ast.ClassDef) and node.name == 'ViewSpec')
    from typing import Literal

    namespace = dict(BaseModel=BaseModel, ConfigDict=ConfigDict, Field=Field,
                     model_validator=model_validator, Literal=Literal, Path=Path)
    exec(compile(ast.Module(body=[view_spec], type_ignores=[]), str(source), 'exec'), namespace)
    plugin_root = Path(__file__).resolve().parent
    metadata = yaml.safe_load((plugin_root / 'metadata.yaml').read_text(encoding='utf-8'))
    assert isinstance(metadata['views'], list)
    page, = [namespace['ViewSpec'].model_validate(declaration) for declaration in metadata['views']]
    assert metadata['astrbot_version'] == '>=4.29.4'
    assert (page.name, page.target) == ('ledger', 'plugin_page')
    assert page.title.strip() and page.description.strip() and not page.actions
    assert (plugin_root / page.entry).is_file()
    print('PASS: metadata.yaml validated by the upstream ViewSpec and ledger entry exists')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--astrbot-source', type=Path, help='AstrBot 4.30 source tree (requires PyYAML and Pydantic 2)')
    args = parser.parse_args()
    check_message_hooks()
    if args.astrbot_source:
        check_view_metadata(args.astrbot_source)
    else:
        print('SKIP: upstream ViewSpec validation (pass --astrbot-source to enable)')
