import json
import tempfile
from pathlib import Path
from engine import Ledger, validate, clean

rows=[dict(m='m1',platform='qq', user_id='123',session='s1',_scope='group',user_text='这个整理做得真细'),dict(m='m2',platform='qq',user_id='123',session='s2',_scope='private',user_text='我常用 Obsidian')]
u=dict(platform='qq',user_id='123',delta=1,evidence=['m1'],notes=[dict(session='s2',profile='偏好 Obsidian',recent='在聊笔记',evidence=['m2'])]); result=dict(pad=dict(p=.4,a=.2,d=0),users=[u]); v=validate(json.dumps(result),rows)
with tempfile.TemporaryDirectory() as d:
 db=Ledger(Path(d)/'test.db'); owner=('qq','123')
 assert db.score(owner)==50 and db.apply('batch1',rows,v,now=50000)
 assert not db.apply('batch1',rows,v,now=50000) and db.apply('batch2',rows,v,now=50001)
 assert db.score(owner)==51 and db.note(owner,'group')==(None,None) and db.note(owner,'private')[1]=='在聊笔记'
 assert abs(db.mood(60801)[0] - .0875)<.0001
 db.db.close()
u['notes'][0]['evidence']=['m1']
try: validate(json.dumps(result),rows)
except ValueError: pass
else: raise AssertionError('cross-session evidence accepted')
assert 'EXAMPLESECRET' not in clean('password: EXAMPLESECRET',500)
print('PASS: validation, group/private scoping, atomic settle, duplicate scoring, PAD decay, redaction')

with tempfile.TemporaryDirectory() as d:
 db=Ledger(Path(d)/'test.db',full_score_uid='123'); owner=('qq','123')
 assert db.score(owner)==100 and db.score(('qq','124'))==50
 with db.db: db.db.execute('INSERT INTO users VALUES (?,?,?)',(*owner,61))
 negative=json.loads(json.dumps(v)); negative['users'][0]['delta']=-1
 assert db.apply('locked',rows,negative,now=50000)
 assert db.score(owner)==100 and db.profiles_page()[1][0]['score']==100
 assert db.note(owner,'private')[1]=='在聊笔记' and db.mood(50000)[0]>0
 assert db.db.execute('SELECT score FROM users').fetchone()[0]==61
 assert db.db.execute('SELECT COUNT(*) FROM scoring').fetchone()[0]==0
 db.db.close()
print('PASS: locked score, profile pagination, unchanged historical score, mood and notes')

from engine import SYSTEM
example = json.loads(SYSTEM.split('）：', 1)[1])
sample = [dict(m='m1', platform='qq', user_id='123', session='s1', _scope='scope', user_text='以后请在原会话回'),
          dict(m='m2', platform='qq', user_id='456', session='s1', _scope='scope', user_text='你还记得恐龙鱼吗')]
with tempfile.TemporaryDirectory() as d:
 db=Ledger(Path(d)/'test.db')
 assert db.apply('new',sample,validate(json.dumps(example),sample),now=50000)
 assert db.note(('qq','123'),'scope')==('偏好我在原会话回复','让我在原会话回复')
 assert db.note(('qq','456'),'scope')==(None,'问我还记不记得恐龙鱼')
 assert db.score(('qq','123'))==50
 example['users'][0]['notes'][0].update(profile=None,recent='喊我出来')
 assert db.apply('later',sample,validate(json.dumps(example),sample),now=50001)
 assert db.note(('qq','123'),'scope')==('偏好我在原会话回复','喊我出来')
 db.db.close()
print('PASS: perspective examples, neutral-score profile creation, and no overwrite from a recent-only note')
