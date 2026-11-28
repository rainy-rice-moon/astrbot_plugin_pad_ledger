import json
import sqlite3
import tempfile
from pathlib import Path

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
