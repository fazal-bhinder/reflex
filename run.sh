pip install -q uv
git remote add up https://github.com/reflex-dev/reflex.git; git fetch -q --tags up main
uv sync -q
docker run -d --name rds -p 6379:6379 redis:latest >/dev/null 2>&1; sleep 2
mkdir -p /tmp/o; git show up/main:reflex/istate/manager/redis.py > /tmp/o/old_redis.py
printf 'from reflex.state import BaseState\nclass S(BaseState):\n    n: int = 0\n' > /tmp/o/st.py
cat > /tmp/o/mix.py <<'P'
import asyncio, time, multiprocessing as mp, sys
sys.path.insert(0,"/tmp/o")
from redis.asyncio import Redis
from reflex_base.state.token import BaseStateToken
from st import S
N=1500
def work(kind, op, ident, q):
    async def f():
        if kind=="old": import old_redis as mod
        else: import reflex.istate.manager.redis as mod
        assert hasattr(mod.StateManagerRedis,"_try_get_queued_lock")==(kind=="new")
        m=mod.StateManagerRedis(redis=Redis.from_url("redis://localhost:6379")); m._oplock_enabled=op
        await m._ensure_lock_task_subscribed(); t=BaseStateToken(ident=ident,cls=S); worst=0
        for _ in range(N):
            a=time.perf_counter()
            async with m.modify_state(t) as s: s.n+=1
            worst=max(worst,time.perf_counter()-a)
            await asyncio.sleep(0)
        await m.close(); q.put((kind,round(worst*1e3,1)))
    asyncio.run(f())
async def total(ident):
    from reflex.istate.manager.redis import StateManagerRedis
    m=StateManagerRedis(redis=Redis.from_url("redis://localhost:6379")); s=await m.get_state(BaseStateToken(ident=ident,cls=S)); await m.close(); return s.n
if __name__=="__main__":
    for op in (False,True):
        q=mp.Queue(); a=time.time(); ident=f"mix{op}"
        ps=[mp.Process(target=work,args=(k,op,ident,q)) for k in ("old","new","old","new")]
        [p.start() for p in ps]; [p.join(120) for p in ps]
        r=[q.get(timeout=5) for _ in ps]; n=asyncio.run(total(ident))
        print("oplock",op,"edits",n,"expected",4*N,"seconds",round(time.time()-a,1),"worst wait ms",r); assert n==4*N
P
for i in 1 2 3; do uv run python /tmp/o/mix.py; done
