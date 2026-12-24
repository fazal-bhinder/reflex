pip install -q uv
git remote add up https://github.com/reflex-dev/reflex.git; git fetch -q --tags up main
uv sync -q
docker run -d --name rds -p 6379:6379 redis:latest >/dev/null 2>&1; sleep 2
R=redis://localhost:6379; T=tests/units/istate/manager/test_redis.py
case $SHARD in
0) REFLEX_REDIS_URL=$R uv run pytest tests/units -q -n logical 2>&1 | grep -E "^FAILED|^ERROR|^E  |passed";;
1) REFLEX_REDIS_URL=$R REFLEX_OPLOCK_ENABLED=true uv run pytest tests/units -q -n logical 2>&1 | grep -E "^FAILED|^ERROR|^E  |passed";;
2) uv run pytest tests/units -q -n logical 2>&1 | grep -E "^FAILED|^ERROR|^E  |passed";;
3) set +e; uv run ruff check . | tail -20; uv run ruff format --diff . 2>&1 | tail -50; uv run codespell reflex/istate/manager/redis.py news $T; uv run pyright reflex/istate tests/units/istate | tail -20;;
4) set +e
cat > /tmp/closed.py <<'P'
import asyncio
from redis.asyncio import Redis
from reflex.istate.manager.redis import StateManagerRedis
async def main():
    from reflex.utils.prerequisites import get_redis
    raw=Redis(port=6379); m=StateManagerRedis(redis=get_redis())
    await raw.set("k_lock", b"id"); await m.redis.ping(); await m.close()
    m._release_lock_in_background(b"k_lock", b"id"); await asyncio.gather(*m._lock_releases)
    print("lock after a release that started after close():", await raw.get("k_lock"))
asyncio.run(main())
P
REFLEX_REDIS_URL=$R uv run python /tmp/closed.py 2>&1 | tail -3
cat > /tmp/drop.py <<'P'
import asyncio, time
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from reflex.istate.manager.redis import StateManagerRedis
from reflex_base.state.token import BaseStateToken
from reflex.state import BaseState
class S(BaseState):
    n: int = 0
down=False
async def handle(r,w):
    global down
    if down: w.close(); return
    ur,uw=await asyncio.open_connection("localhost",6379)
    async def up():
        global down
        while d:=await r.read(65536):
            uw.write(d); await uw.drain()
            if b'"PX"' in d:      # the acquire: redis gets it, the reply is dropped
                await asyncio.sleep(.05); down=True; w.close(); uw.close(); asyncio.get_running_loop().call_later(DOWN, back); return
    async def dn():
        while d:=await ur.read(65536):
            if arm: await asyncio.sleep(.2)
            w.write(d)
    await asyncio.gather(up(),dn(),return_exceptions=True)
arm=True
def back():
    global down; down=False
async def main():
    global DOWN
    raw=Redis(port=6379)
    for DOWN in (0.0,):
        srv=await asyncio.start_server(handle,"localhost",7000)
        m=StateManagerRedis(redis=Redis(port=7000,retry=Retry(NoBackoff(),0))); t=BaseStateToken(ident="d",cls=S); k=m._lock_key(t)
        await raw.delete(k)
        a=time.time()
        try:
            async with m.modify_state(t) as s: s.n+=1
            print("no error?")
        except Exception as e: print("event failed after %.2fs: %r"%(time.time()-a,e))
        await asyncio.sleep(1)
        print("lock 1 s later:", await raw.get(k), "ttl ms", await raw.pttl(k))
asyncio.run(asyncio.wait_for(main(),20))
P
for v in up/main HEAD; do git checkout -q $v -- reflex/istate/manager/redis.py; echo "== $v"; uv run python /tmp/drop.py 2>&1 | tail -6; done
git checkout -q up/main -- reflex/istate/manager/redis.py; echo "== new tests on old code"; REFLEX_REDIS_URL=$R uv run pytest $T -q -k "unreachable or lost_reply or full_connection or background" 2>&1 | grep -E "^FAILED|passed|failed" | cut -c1-230
git checkout -q HEAD -- reflex; echo "== repeat"; for i in 1 2 3 4 5; do REFLEX_REDIS_URL=$R uv run pytest $T -q -k "unreachable or lost_reply or full_connection or background" 2>&1 | tail -1; done;;
esac
