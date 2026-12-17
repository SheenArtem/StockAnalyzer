from pathlib import Path
from datetime import datetime, timezone, timedelta
import tempfile,unittest,io,copy
from unittest.mock import patch
root=Path(__file__).resolve().parent
import pair,slots
class Weekly(unittest.TestCase):
 def setUp(self):
  x=tempfile.TemporaryDirectory(dir=root);self.addCleanup(x.cleanup)
  self.p=Path(x.name);self.one=self.p/'one';self.two=self.p/'two';self.one.mkdir();self.two.mkdir()
  p=patch.object(slots,'HERE',self.p);p.start();self.addCleanup(p.stop)
  now=datetime.now(timezone.utc);self.after=(now+timedelta(hours=5)).isoformat();self.before=(now-timedelta(hours=5)).isoformat()
  self.week=dict(status='limited',source='mock',observed_at=self.before,overage_enabled=False,windows=[dict(name='fableWeekly',minutes=10080,used_pct=100,reset_at=self.after)])
 def test_reset(self):
  receipt=pair.select(self.one,self.week,save=True)
  self.assertEqual(receipt['until'],self.after)
  self.assertEqual(receipt,pair.select(self.two,{},save=False))
  slots.write(self.one/'plan.json',dict(fable_week=receipt))
  slots.write(self.p/'fable-week.json',dict(receipt,until=self.before))
  self.assertIsNone(pair.select(self.two,{},save=False))
  self.assertEqual(receipt,pair.select(self.one,{},save=False))
 def test_exceptions(self):
  for m in [dict(used_pct=99),dict(name='weekly'),dict(minutes=300),dict(reset_at=None),dict(reset_at=self.before)]:
   q=copy.deepcopy(self.week);q['windows'][0].update(m)
   self.assertIsNone(pair.select(self.one,q,save=True))
  self.assertIsNone(pair.select(self.one,dict(self.week,overage_enabled=True),save=True))
  self.assertFalse((self.p/'fable-week.json').exists())
 def test_block(self):
  z=dict(claude=dict(window='fableWeekly',observed_at=self.before,retry_at=self.after))
  slots.write(self.p/'holds.json',z);self.assertEqual(pair.select(self.one,{},save=False)['until'],self.after)
  z['claude']['window']='5h';slots.write(self.p/'holds.json',z);self.assertIsNone(pair.select(self.one,{},save=False))
 def test_strength(self):
  q=[dict(id='gpt-6.3-astra',efforts=[dict(value='ultra')])]
  with patch.object(slots,'orca',return_value={'models':q}),patch.object(pair,'_cli',return_value=['gemini-4-neon-xhigh\tfixture','gemini-4-neon-high\tfixture','gemini-4-neon-ultra-preview\tfixture']):
   rp,_=pair.discover();self.assertEqual(rp['astra']['effort'],'ultra');self.assertEqual(rp['neon']['effort'],'xhigh')
  with patch.object(slots,'orca',return_value={'models':q}),patch.object(pair,'_cli',return_value=['gemini-4-neon-high\tfixture']):
   with self.assertRaises(pair.Blocked):pair.discover()

 def test_opus_assessment_only_for_verified_week(self):
  for week,short,reset,alert in [('0','20',self.after,True),('2','0',self.after,False),
                                 ('0','99','',False),('30','28',self.after,False)]:
   with self.subTest(week=week,short=short,reset=reset):
    sample=[f'Gemini Models\tWeekly Limit Remaining\t{week}%\t{reset}',
            f'Gemini Models\tFive Hour Limit Remaining\t{short}%\t{self.after}']
    with patch.object(pair,'_cli',return_value=sample) as cli, patch('sys.stderr',new_callable=io.StringIO) as err:
     state=pair.usage()
     cli.assert_called_once_with('usage')
     self.assertEqual('Opus' in err.getvalue(),alert)
     self.assertEqual(state['status'],'limited' if '0' in (week,short) else 'ok')
