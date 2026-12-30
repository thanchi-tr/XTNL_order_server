"""Rig smoke test: migrate, start, wait for LEADER + gate, stop cleanly."""
import asyncio, sys, time
sys.path.insert(0, ".")
from tests.chaos import rig

async def main() -> None:
    print(rig.stack_up()[-200:])
    print("migrate exit", rig.migrate())
    sup = rig.Supervisor(rig.OUT / "smoke.log")
    sup.start()
    ok, s, h = await rig.wait_for(rig.recovered, 240)
    print("recovered", ok, round(s, 1), h)
    print("pids", sup.engine_pids())
    sup.stop()
    print("exits", sup.exits)

asyncio.run(main())
