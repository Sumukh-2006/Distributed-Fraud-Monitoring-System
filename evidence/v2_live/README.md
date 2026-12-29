# The live system over time

Once a minute, a logger records whether the page is up to date, how long batches take, restarts, memory and disk
(`deploy/soak.py`). Payments arrive at about one a second, on one 4-core machine in Azure and on a Mac.

**Both runs passed**: the page was never out of date and nothing restarted. The Mac's run was planned for 7 days. We ended it
after 37 hours, on 28 December 2026, to move to the new website, so it shows nothing about problems that need days to appear.

| | Azure | Mac |
|---|---:|---:|
| Planned length | 24 hours | 7 days, ended early |
| Measured | 24.0 h | 36.9 h |
| Page under a minute old | 1,391 of 1,391 checks | 2,136 of 2,136 checks |
| Restarts | 0 | 0 |
| 95% of batches took at most (first tenth of the run, last tenth) | 6.4 s, 6.4 s | 7.0 s, 4.0 s |
| 95% of payments decided within (typical) | 14.2 s | 12.8 s |

The Mac was also used for other work during its run, such as rendering video, so its batch times go up and down.
On Azure, disk use grew by 82 MB an hour, or about 2 GB a day. With 49 GB free, that is roughly three weeks before old logs and data
would need clearing. Batches took longer than 10 s only in the first minutes after the start.

## The new website on Azure

On 28 and 29 December 2026 the same Azure machine ran the final version with the new website. This time the logger also opened
the website and its data once a minute, the way a visitor's browser does. The run was planned for 24 hours and we ended it after 22.8.

| | Result |
|---|---:|
| Page under a minute old | 1,313 of 1,313 checks |
| Website answered with live data | 1,313 of 1,313 checks |
| Time to answer, measured on the machine | half within 0.10 s, slowest 0.34 s |
| Restarts | 0 |
| 95% of batches took at most (first tenth, last tenth) | 6.6 s, 6.4 s |
| 95% of payments decided within (typical) | 14.4 s |

The hourly clean-up holds scoring back for a moment. In the two we looked at, 26 and 28 payments waited more than 25 s.
Worker memory rose to 2,410 MB of its 2,600 MB limit, the same level as in the first 24-hour run (2,415 MB). That leaves little room, so
a run of several days should have a higher limit.

## Checked against the truth

The website replays two hours recorded on the Mac on 28 December 2026, from 11:40 to 13:40. The scoring job never sees which payments
are fraud, so afterwards we compared its decisions with the generator's own labels. Attacks launched from the site are left out.

| Fraud in the normal traffic | Stopped (review or block) |
|---|---:|
| Stolen account | 17 of 17 |
| Mule ring | 30 of 35 |
| Rapid burst | 25 of 29 |
| Large amount | 3 of 3 |
| Round trip | 0 of 3 |
| **All** | **75 of 88 (85%)** |

Of 5,829 honest payments, 38 were stopped by mistake, or 6.5 in every 1,000. The offline test says 86% and 6.3, so the live system
does what the test promised. Two hours is a small sample, so single rows can differ by chance.

We chose the time slot because a ring was due in it. An earlier recording stopped only 1 of 13 stolen-account payments, because the
repeating traffic had made the thieves' phones familiar. The [interview guide](../../docs/v2/INTERVIEW.md#tell-me-about-a-hard-bug) explains the fix.

## Stopping and starting the server

After the 24 hours the server was stopped and started once. The start command took 47 s. When we looked 3 minutes later, every part was running
and new payments were being scored. The first batches took up to 25 s. Because some payments had to wait, 95% were decided within 148 s
instead of the usual 14 s. By the fifth batch it was down to 7 s.

## The first run failed

It lasted 1.5 hours. The page was up to date in only 67% of the checks, and the job restarted 3 times. After about 15 minutes the
driver could not reserve memory for a join, so the page stood still for 8 minutes until the join timed out. Finished batches were never
released from memory. The cause and the fix are in the [interview guide](../../docs/v2/INTERVIEW.md#tell-me-about-a-hard-bug), and the log is
`azure-first-run-failed.jsonl`.

## Worker memory

The memory of each Spark worker rose at first, from about 1.7 GB to 2.2 GB of its 2.6 GB limit, and then levelled off. The largest
part is the executor's heap, which is capped at 1 GB. On Azure the heap was full after about 17 hours, and in the last 6 hours the total grew by
less than 15 MB. No process was killed. On the Mac it also stayed level, from about the 15th hour to the end.

## Other checks on the live site

| Check | Result |
|---|---|
| Deleted the server and created it again from `main` | The site answered after 4 min 31 s |
| Scored recent payments again offline and compared them | 305 checked, 0 different |
| Looked for open ports from outside | Only 443, and 22 for the address that set it up |
| Hourly clean-up on live tables | Finishes every hour, without interrupting scoring |

The full logs are `azure-24h.jsonl`, `mac-37h.jsonl` and `azure-new-site-23h.jsonl`. Sum it up with `python3 deploy/soak.py report evidence/v2_live/azure-24h.jsonl`.
