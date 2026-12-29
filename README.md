<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg">
  <img src="docs/assets/banner-light.svg" width="100%" alt="Fraud Monitor: Catches suspicious payments as they happen.">
</picture>

<br><br>

<img src="https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka">
<img src="https://img.shields.io/badge/PySpark-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="PySpark">
<img src="https://img.shields.io/badge/Apache_Iceberg-2a7de1?style=flat-square" alt="Apache Iceberg">
<img src="https://img.shields.io/badge/HDFS-b58900?style=flat-square&logo=apachehadoop&logoColor=white" alt="HDFS">
<img src="https://img.shields.io/badge/JavaScript-F7DF1E?style=flat-square&logo=javascript&logoColor=black" alt="JavaScript">
<img src="https://img.shields.io/badge/WebGL-990000?style=flat-square&logo=webgl&logoColor=white" alt="WebGL">

</div>

## Watch it

https://github.com/user-attachments/assets/77caccbe-a21b-4670-9c38-19183d59a4e4

**[Open the demo](https://dist-fraudwatch.vercel.app/)** to try it yourself. It is always on, and a short tour shows you around. When the live system is running, the page shows live payments and you can launch a fraud. When it is not, the page replays a recorded run and says so.

## What it does

Synthetic payments stream through Kafka. Spark scores each one within seconds as **approve**, **review** or **block**, with reasons in plain English. Three detectors work together, because each misses something:

| Detector | Good at | Misses |
|---|---|---|
| Four fixed rules | Very large payments and rapid bursts | Anything within the limits |
| Behaviour model | Payments unusual for that account | Mule payments that look normal one by one |
| Account graph | Groups moving money together | A single stolen phone |

## Does it work?

Measured once on two days of payments that were never used for training or tuning (86,532 payments, 793 of them fraud):

| | PR-AUC | Fraud flagged | False alerts per 1,000 honest payments |
|---|---:|---:|---:|
| Rules only | 0.164 | 26% | 7.3 |
| Behaviour model only | 0.749 | 80% | 6.8 |
| **All three together** | **0.815** | **86%** | **6.3** |

The graph raises the share of mule-ring payments flagged from 68% to 90%. Full tables, including where the combination is worse: [results](docs/v2/RESULTS.md).

## We tried to break it

The same 5,000 payments were scored with and without each failure, and every stored row was compared.

| What we did | Longest pause | Rows different |
|---|---:|---:|
| Killed a Spark worker | 12 s | 0 of 5,000 |
| Killed the driver | 58 s | 0 of 5,000 |
| Stopped the Spark master for 30 s | 14 s | 0 of 5,000 |
| Killed a Kafka broker | 19 s | 0 of 5,000 |
| Killed an HDFS data node | 13 s | 0 of 5,000 |
| Stopped the HDFS NameNode for 30 s | 97 s | 0 of 5,000 |
| Sent every payment twice | 12 s | 0 of 5,000 |

That was on one computer ([report](evidence/v2_failures/README.md)). On three separate Azure machines we also switched one off without a shutdown, which took away a Kafka broker, a data node and half of the Spark workers at once. After a pause of 163 s the results were again identical ([report](evidence/v2_cluster/README.md)).

The live system then ran **24 hours on Azure and 37 hours on a Mac without a restart**, and the page was up to date in all 3,527 checks. The first attempt had failed after 15 minutes and led to a memory fix ([report](evidence/v2_live/README.md)).

## How fast is it?

On one 4-core machine it keeps up with **500 payments a second**. Half are decided within 12.5 s and 95% within 19 s, including the wait for the next 10-second batch. The first measurement could not keep up with 200, and finding out why made the slowest decisions about 15 times faster. Method, causes and limits: [speed test](evidence/v2_speed/README.md).

## How it works

```mermaid
flowchart TB
  replay[Payment replay] --> kafka[Kafka]
  kafka --> spark[Spark, every 10 seconds]
  spark --> rules[Fixed rules]
  spark --> behaviour[Behaviour model]
  spark --> links[Account graph, every minute]
  rules --> decide[Combined score and reasons]
  behaviour --> decide
  links --> decide
  decide --> iceberg[Iceberg tables on HDFS]
  iceberg --> site[Website]
```

## What it does not prove

- The payments are synthetic and we designed the fraud, so these scores show that the system works, not how it would do at a bank. On IBM's public dataset the same approach reaches a PR-AUC of only 0.206, where chance is 0.001 ([details](evidence/v2_external/README.md)).
- It is near real-time. The graph is 30 to 90 seconds old, so the first payments of a ring can pass.
- The HDFS NameNode and the Spark driver are single points of failure. The system recovers, but it pauses.
- The live site runs on one machine. The three-machine cluster was a temporary test.

## Run it yourself

Only the website, with the recorded run. Then open http://localhost:8000:

```bash
git clone https://github.com/Sumukh-2006/Distributed-Fraud-Monitoring-System.git
cd Distributed-Fraud-Monitoring-System
python3 -m http.server -d site
```

The whole live system, with Docker and about 12 GB of memory. The same website then shows live data at http://localhost:8501:

```bash
docker compose -f deploy/compose.yml up -d --build
```

To run the tests, with Docker as the only requirement:

```bash
docker compose -f deploy/compose.test.yml run --rm --build test
```

More: [run the live demo, step by step (PDF)](docs/v2/LIVE_DEMO.pdf), [put it online](docs/v2/HANDOVER.md), [questions and answers](docs/v2/INTERVIEW.md), [study guide](docs/v2/STUDY_GUIDE.md), [dataset card](docs/v2/DATASET_CARD.md).

## The first version

Version 1 used the four rules only and ran on three laptops. Its [video](https://github.com/user-attachments/assets/3fb17a78-c043-4107-b4e5-d0fc084e87ad), [technical guide](docs/GUIDE.md) and [evidence](evidence/README.md) are still here, and its rules still run inside version 2. Run through the version 2 stack, they still match the original answer key: all 1,990 decisions and all 129 alerts ([check](evidence/v2_rules_mode/README.md)).

<details>
<summary><b>The exact rules</b></summary>

<br>

| Rule | Fires when |
|---|---|
| R1 | One INR payment of ₹50,000 or more |
| R2 | 5 or more payments from one account in 2 minutes |
| R3 | 2 or more INR payments totalling over ₹6,00,000 in 2 minutes |
| R4 | 3 or more payments to the same destination in 2 minutes |
| R5 | Adds up R1 to R4 to reach the final verdict |

</details>

## Who built it

| | |
|---|---|
| [**Sumukh Shandilya**](https://github.com/Sumukh-2006) | Storage and compute backend (HDFS, Iceberg and the Spark executors), verifier, Spark SQL endpoint, website |
| [**Shashank Keshava Murthy**](https://github.com/youngcaptainkeos) and [**V Saatwik**](https://github.com/Saatwik-V) | Streaming engine, Kafka ingestion and experiments |
