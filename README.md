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
<img src="https://img.shields.io/badge/Streamlit-FF4B4B?style=flat-square&logo=streamlit&logoColor=white" alt="Streamlit">

</div>

## Watch it in under a minute

https://github.com/user-attachments/assets/3fb17a78-c043-4107-b4e5-d0fc084e87ad

**[Open the demo dashboard](https://distributed-fraud-monitoring-system.streamlit.app/)** (runs on the bundled test dataset)

## What it does

Payments stream in, and each one gets a clear verdict: **approve**, **review** or **block**. Every alert comes with a plain-English reason. The whole thing runs across several machines and keeps going when one of them fails.

<table>
  <tr>
    <td width="33%" valign="top"><h3>Four warning signs</h3>One huge payment, a rapid burst, a large total, or repeated transfers to the same account.</td>
    <td width="33%" valign="top"><h3>A clear verdict</h3>No signs means approve. One means review. Two or more means block.</td>
    <td width="33%" valign="top"><h3>Checked, not assumed</h3>A separate verifier compares every decision with a known answer key.</td>
  </tr>
</table>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/flow-dark.svg">
  <img src="docs/assets/flow-light.svg" width="100%" alt="Kafka to Spark to Iceberg on HDFS, then the dashboard and verifier">
</picture>

## We tried to break it

| What we did | What happened |
|---|---|
| Normal run | **1,990 decisions, 129 alerts, 0 mismatches** |
| Killed a worker mid-run | Spark replaced it, results still matched |
| Killed the master and driver | Resumed from the same checkpoint after a manual restart, results still matched |
| Sent data under 1 minute late | Accepted, no decision changed |
| Sent data over 1 minute late | 7 late rows left out, as designed |

Our first full run failed because of a timezone bug, and the verifier caught it. Logs, reports and screenshots are in [`evidence/`](evidence/README.md).

## The dashboard

<img src="docs/assets/screen-1.png" alt="FraudWatch dashboard showing totals, rule activity and charts">

<sub>Running in demo mode on the project's test dataset.</sub>

## Try the dashboard

Open it [online](https://distributed-fraud-monitoring-system.streamlit.app/), or run it yourself. This part needs no cluster:

```bash
git clone https://github.com/Sumukh-2006/Distributed-Fraud-Monitoring-System.git
cd Distributed-Fraud-Monitoring-System
pip install -r requirements.txt
streamlit run vm4/dashboard/app.py
```

To run the tests, with Docker as the only requirement:

```bash
docker compose -f deploy/compose.test.yml run --rm --build test
```

For the full cluster, rules and table layouts, see the [technical guide](docs/GUIDE.md).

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
| [**Sumukh Shandilya**](https://github.com/Sumukh-2006) | Storage and compute backend (HDFS, Iceberg and the Spark executors), verifier, Spark SQL endpoint, dashboard |
| [**Shashank Keshava Murthy**](https://github.com/youngcaptainkeos) and [**V Saatwik**](https://github.com/Saatwik-V) | Streaming engine, Kafka ingestion and experiments |
