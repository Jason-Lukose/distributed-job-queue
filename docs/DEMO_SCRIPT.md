# Demo script (about 4 and a half minutes)

Run every command from the repository root. Use two terminals: A for the load, B for everything else.

## Before recording

- [ ] Run `make down`, then `make up`, then `make smoke`. This gives empty data, and the build output stays out of the video. `make down` deletes all local data.
- [ ] Run `make key`, which makes a key for the tenant `demo`, and keep it for this recording only. `make down` deletes it afterwards.
- [ ] Run `make demo`, sign in at http://localhost:8081 with the key, and check that the page shows its jobs.
- [ ] No secrets on screen: no key, `.env` file, password, or shell history. Paste the key while the recording is paused.
- [ ] Turn notifications off.
- [ ] Close private windows, tabs, and files. Hide bookmarks and the desktop.
- [ ] Use synthetic data only.
- [ ] Practise once. Then run `make down` and repeat the steps above. The old key no longer works, so make a new one.
- [ ] Watch the whole video before publishing it.

## Script

| Time | On screen | Say |
|---|---|---|
| 0:00 | Title: "What happens to your job when a server dies?" | "Say your app has to send a webhook, or process a file. It is slow, so you do it in the background. Then the server doing it crashes. Is the work still going to happen? Or did it just vanish, with nobody noticing? Your user was told it was accepted. That promise is what this project is about." |
| 0:25 | The diagram under "How it works" in the README | "This is a job queue. A client sends a job. The service saves it in a database before it says yes. The database is the record of every job. Kafka only tells workers that there is something to do. If a message is lost, it can be sent again, because the job is still in the database." |
| 0:50 | Terminal B: `docker compose ps` | "The whole system is already running on my laptop, started with one command, make up. There is an API, a status page, a publisher, two schedulers, and four workers. Callers need a key, and the connections are encrypted." |
| 1:05 | Terminal A: `docker compose run --rm check load -n 2100 -over 70s -wait 4m -expect-crash -tenant demo` | "Now I send two thousand one hundred jobs over about seventy seconds. Some compute checksums, some call a test web server, and some are built to fail now and then. The program remembers every job that was accepted. At the end it asks about each one." |
| 1:25 | Terminal B, about 20 seconds after the load started: the **kill command** below, then `docker compose ps -a worker` | "While they run, I kill a worker. Not a polite shutdown. It is picked because it is busy right now. You can see it has exited, and nothing will restart it. It was in the middle of jobs, and it never got to say so." |
| 1:45 | Terminal A still running. Show the README diagram again. | "Each worker holds a job on a lease, like a short loan. It has to keep renewing it. A dead worker stops renewing. After about thirty seconds the lease runs out, and another worker takes the job. Every claim also gets a higher number. So if the old worker was only frozen, and wakes up late, its result is refused. This does mean a job can run more than once. The promise is at least once, so the work must be safe to repeat." |
| 2:30 | Terminal A: the summary. Point at `accepted`, `missing`, `unfinished`, `leases expired`, `PASS` | "Here is the result. Look at missing and unfinished. Both are zero. The expired leases are the jobs the dead worker was holding. They were run again by the others." |
| 2:50 | Terminal B: `make up`, then `docker compose run --rm check dead -n 1 -tenant demo` | "I bring the worker back. Then I send one job that is built to fail for good. A job like that is not thrown away. It is marked dead and kept, so a person can look at it." |
| 3:05 | Browser: http://localhost:8081, already signed in. Filter by dead, open the `flaky` job with one attempt, show the attempt, press **Replay**, refresh | "This page lists the jobs. I filter for dead ones and open it. I can see which worker tried it and what went wrong. Then I press replay. It runs again under the same ID, and keeps its history. This one fails again, because it was built to. With a real fault, you would fix the cause first and then replay." |
| 3:35 | [Results](results/2026-12-25-m5-login-and-tls.md#speed), the first table | "One number. In a separate load test, it took one thousand jobs a second for ten minutes, and answered ninety-nine percent of submissions within about fourteen milliseconds. That was on a laptop with a simulated slow disk, so a real server will differ." |
| 3:55 | [Load results](results/2026-12-25-m4-load.md#what-limits-it-now), "What limits it now" | "And one weakness. If jobs arrive much faster than that, it does not just level off. Calls start to time out, and it gets less done, not more. It should turn calls away early, and it does not yet. No accepted job was lost in those runs, but that is still a real gap." |

## The kill command

It kills the worker that holds the most running jobs.

```bash
docker kill --signal KILL "$(docker compose exec -T postgres psql -U jobqueue -Atc "SELECT lease_owner FROM jobs WHERE status = 'running' GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")"
```

## If a take goes wrong

- The load prints `no lease expired`: the worker was not holding a job. Run `make up` and record that part again.
- The kill command fails: no job was running. Start the load again, and wait about 20 seconds.
- Run `make up` after any take, to bring the killed worker back.

## After recording

Run `make down`. It stops everything and deletes the local data.
