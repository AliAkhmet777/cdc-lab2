# Notes

Team: Ali Akhmet (solo)

**How to run my image:**

```bash
docker pull ghcr.io/aliakhmet777/cdc-lab2:<full SHA of the latest commit on main>
IMAGE=ghcr.io/aliakhmet777/cdc-lab2:<full SHA of the latest commit on main> docker compose up     # three nodes on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

Without the registry: `docker build -t lab2-node . && docker compose up`. Each container needs `NODE_ID` and `PEERS`;
the server listens on port 8000 and is written in plain Python (standard library only).

**One design decision and why:**

All traffic between two nodes goes through one reliable FIFO channel per peer (`Channel` in `node.py`).
Every message gets a sequence number. A background thread per peer sends the unacknowledged messages over
HTTP with a 1 s timeout and retries until the receiver answers with the highest number it accepted. The receiver
accepts only the next expected number, skips duplicates and stops at a gap. This gives three guarantees at once:
nothing is lost while a link is cut, nothing is handled twice (retries carry the same number), and messages
from one node arrive in the order they were sent. Chat, store replication, transfers and snapshot markers all use
this channel, so Part 3 only has to wait for messages from *other* nodes (the `seen` counters), and the
Chandy-Lamport snapshot in Part 6 gets the FIFO channels it requires: a marker can never overtake a transfer
that was sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The tests passed on GitHub, but the `publish` job failed. I opened the failed run in the **Actions** tab and read the
log of the step `Run image=...`: all image layers were uploaded, and then the registry answered `error from registry: denied`,
so the workflow token was not allowed to write the package. The code was fine; the repository's
**Settings → Actions → General → Workflow permissions** were set to read-only. I switched them to
**Read and write permissions** and pushed again. The first commit whose image was published:
https://github.com/AliAkhmet777/cdc-lab2/commit/d1cd23452221b3d77a36bc68bc7ce66a20a271e7
