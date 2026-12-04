import asyncio, tempfile, base64
from aiohttp.test_utils import TestClient, TestServer
from app import Collector,make_app,TOPICS,STEP,bucket
async def main():
    with tempfile.TemporaryDirectory() as d:
        c=Collector(d+'/test.sqlite'); s=STEP*100; c.begin(s-1000); c.feed({'op':'subscribe','success':True},s-500)
        for i,side,q in [(1,'Buy',2),(2,'Sell',1),(1,'Buy',2)]:
            c.feed({'topic':TOPICS[0],'data':[{'T':s+1000,'i':str(i),'v':str(q),'p':'55000','S':side}]},s+1000)
        for i in range(180):
            t=s+i*1000;c.feed({'topic':TOPICS[1],'type':'snapshot','ts':t,'data':{'b':[['54999','2']],'a':[['55000','1']]}},t)
        c.feed({'topic':TOPICS[2],'data':[{'start':s,'confirm':True,'open':'55000','high':'55001','low':'54999','close':'55000','volume':'3'}]},s+STEP)
        c.flush(s+STEP+15000); assert c.db.execute('SELECT buy,sell,delta,usable FROM bars').fetchone()==(2.,1.,1.,1)
        c.begin(s+STEP+1000); c.feed({'op':'subscribe','success':True},s+STEP+1000)
        c.feed({'topic':TOPICS[2],'data':[{'start':s+STEP,'confirm':True,'open':'55000','high':'55001','low':'54999','close':'55000','volume':'3'}]},s+2*STEP)
        c.flush(s+2*STEP+15000); assert c.db.execute('SELECT usable FROM bars ORDER BY start DESC LIMIT 1').fetchone()==(0,)
        token='a'*32; pw='b'*20
        async with TestClient(TestServer(make_app(c,pw,token,False))) as client:
            assert (await client.get('/api/state')).status==401
            assert (await client.post('/hook/wrong',data='x')).status==404
            assert (await client.post('/hook/'+token,data='x')).status==400
            msg='V4.26 LONG | BTCUSDT.P | 55000.0 | P 92.4% | A'
            for _ in range(2): assert (await client.post('/hook/'+token,data=msg)).status==200
            a='Basic '+base64.b64encode(('admin:'+pw).encode()).decode(); r=await client.get('/api/state',headers={'Authorization':a}); j=await r.json(); assert len(j['alerts'])==1 and j['stored']==2 and j['checks_passed']==1
            assert (await client.get('/',headers={'Authorization':a})).status==200
        print('PASS: aggregation, deduplication, partial bar rejection, authentication, webhook parsing, state endpoint')
asyncio.run(main())
