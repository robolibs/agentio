"""Two agents in one process: list the composition and watch a topic appear.

Build the module first: `oslo make bind-py`, then install the wheel.
"""

import agentio

seed = agentio.Agent(name="py-seed", random=True, allow_any=True, metadata={"role": "seed"})
client = agentio.Agent(name="py-client", random=True, allow_any=True, bootstrap=[seed.did()])

watch = client.watch("/py")
publisher = seed.publish("/py/hello")

record = client.wait_for_topic("/py/hello", 5.0)
print("found", record["topic"], "hosted by", record["machine_name"])

event = watch.next(5.0)
print("event", event["event"], event["topic"])

for peer in client.peers():
    print("peer", peer["name"], peer["metadata"])

subscriber = client.subscribe("/py/hello", wait_s=5.0)
print("subscribed:", type(subscriber).__name__)
