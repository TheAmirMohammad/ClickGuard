# Building a Fraud Generator Before the Detector: Why Synthetic Adversarial Simulation is Step Zero

**Author:** Amir Mohammad  
**Topic:** Adversarial Simulation, Machine Learning Evals, Synthetic Data Engineering

---

## 1. The Cold-Start Paradox in Ad-Fraud Engineering

When embarking on the creation of a fraud detection pipeline, engineers and data scientists routinely face an intractable chicken-and-egg dilemma:

> *You cannot validate fraud detection heuristics or train machine learning models without labeled ground-truth data.  
> But you cannot collect labeled ground-truth fraud data until your detection pipeline is already running in production.*

In commercial ad-tech and gaming environments, relying solely on production logs to train initial fraud models is fraught with critical flaws:

1. **Extreme Label Scarcity & Delay:** Real-world ad fraud labels rarely exist in real time. They arrive weeks or months later in the form of advertiser dispute chargebacks, clawback invoices, or third-party audit reports (e.g., DoubleVerify or IAS audit logs).
2. **Confirmation Bias (The "Survivorship" Trap):** Production labels are biased toward the fraud patterns your legacy rules *already caught*. If your old system only checked for bot user-agents, your historical data will only have labels for bot user-agents. Sophisticated click injection and headless datacenter proxies will masquerade as "legitimate" traffic in your training sets.
3. **No Ground Truth for Benchmark Reproducibility:** Without absolute ground truth, you cannot calculate real **Precision, Recall, F1-Score, or False Positive Rates**. You are left guessing whether a rule tweak caught 500 new fraudsters or blocked 500 of your best paying customers.

The solution is an engineering paradigm shift: **Before writing a single detection rule or training a single model, build the adversarial traffic generator first.**

```
                     TRADITIONAL (BROKEN) WORKFLOW
  [ Write Heuristics ] ──► [ Deploy to Prod ] ──► [ Guess Accuracy on Unlabeled Data ]
                                                              ▲
                                                              │ (Blind Guesswork)
                                                              
                     ADVERSARIAL SIMULATION WORKFLOW
  ┌────────────────────────────────────────────────────────┐
  │ 1. Build Synthetic Generator                           │
  │    - Model human cognitive click latency (lognormal)   │
  │    - Model residential vs datacenter IP topologies     │
  │    - Inject 5 distinct adversarial attack vectors      │
  │    - Emit 100% immutable ground-truth labels           │
  └────────────────────────┬───────────────────────────────┘
                           │
                           ▼
  ┌────────────────────────────────────────────────────────┐
  │ 2. Offline Model Training & Calibration                │
  │    - Train Isolation Forest on known feature spaces    │
  │    - Establish statistical drift baselines             │
  └────────────────────────┬───────────────────────────────┘
                           │
                           ▼
  ┌────────────────────────────────────────────────────────┐
  │ 3. Automated Benchmark & Stress Testing                │
  │    - Measure exact Precision, Recall, and F1           │
  │    - Validate zero false-positive rate on human users  │
  └────────────────────────────────────────────────────────┘
```

---

## 2. Modeling the Physical and Cognitive Laws of Ad Telemetry

A naive synthetic data generator that emits purely random values (e.g., `random.randint()`) produces useless noise. Machine learning models will simply learn random artifact correlations.

To build a generator that trains production-ready models, the generator must simulate the **physical, temporal, and behavioral constraints of human interaction**.

In **ClickGuard**, our generator ([internal/generator/generator.go](file:///Users/AmirMohammad/Codes/ClickGuard/internal/generator/generator.go)) models five core behavioral vectors:

### A. Human Cognitive Reaction Latencies
When a human sees a banner or video ad, visual perception, cognitive processing, decision-making, and physical muscle actuation take time. Human click latencies follow a **log-normal distribution**:

$$\text{Delay}_{\text{human}} \sim \text{Lognormal}(\mu = 1.6, \sigma = 0.45)$$

- **Median Human Delay:** ~4.5 to 5.2 seconds.
- **Physical Human Limit:** Extremely rare below 1.2 seconds; physically impossible below 100 milliseconds.
- Any click arriving under 80 milliseconds after an impression render is an immediate mathematical signal of programmatic click injection.

```go
// Normal human click latency simulation in Go
delaySec := math.Exp(g.rng.NormFloat64()*0.45 + 1.6) // Median ~5.0 seconds
if delaySec < 1.2 {
    delaySec = 1.2
} else if delaySec > 35.0 {
    delaySec = 35.0
}
clickTime := impressionTime.Add(time.Duration(delaySec * 1000) * time.Millisecond)
```

### B. Network and Autonomous System (ASN) Topology
Human users browse the internet through residential Internet Service Providers (Comcast, AT&T, Vodafone, Deutsche Telekom, Jio) or cellular carriers.

Automated click scrapers and headless bots typically execute on cloud hosting providers (Amazon Web Services, Google Cloud, DigitalOcean, Hetzner, OVH) because hosting thousands of scraper instances on cloud VPS nodes is cheap and scalable.

The generator maintains separate pools for:
- Residential subnet IPs with realistic browser user agents.
- Datacenter CIDR ranges (e.g., `3.0.0.0/8`, `35.0.0.0/8`, `159.65.0.0/16`) paired with script user agents (`python-requests`, `Puppeteer`, `HeadlessChrome`).

---

## 3. Modeling Adversarial Fraud Topologies

The generator must simulate real-world attack vectors with mathematical precision. In ClickGuard, we model five distinct fraud archetypes:

```
┌────────────────────────────────────────────────────────────────────────────┐
│                       SIMULATED AD FRAUD ARCHETYPES                        │
├───────────────────────┬────────────────────────────────────────────────────┤
│ Fraud Pattern         │ Mathematical / Behavioral Signature                │
├───────────────────────┼────────────────────────────────────────────────────┤
│ 1. Click Injection    │ Impossibly fast click delay: Delta ~ U(10ms, 55ms).│
│                       │ Simulates malware listening for install broadcasts.│
├───────────────────────┼────────────────────────────────────────────────────┤
│ 2. Orphan Clicks      │ Clicks with non-existent or expired impression IDs.│
│                       │ Simulates attribution theft without serving ads.   │
├───────────────────────┼────────────────────────────────────────────────────┤
│ 3. Click Flood        │ Single Device ID / IP issuing > 10 clicks in 5 sec.│
│                       │ Simulates automated budget exhaustion scripts.     │
├───────────────────────┼────────────────────────────────────────────────────┤
│ 4. Datacenter Crawlers│ Clicks originating from AWS/GCP/Hetzner hosting IP │
│                       │ blocks rather than residential end-user devices.   │
├───────────────────────┼────────────────────────────────────────────────────┤
│ 5. Headless Bots      │ Robotic user agents: Puppeteer, Playwright, Scrapy.│
│                       │ Simulates automated web scraping and click farms.  │
└───────────────────────┴────────────────────────────────────────────────────┘
```

Because the generator controls the simulation, every emitted record includes **immutable ground truth**:
```json
{
  "event_id": "clk_88b12f49",
  "event_type": "click",
  "campaign_id": "camp-finance-us",
  "device_id": "dev_bot_cluster_01",
  "ip": "3.80.11.23",
  "user_agent": "Mozilla/5.0 ...",
  "impression_id": "imp_10928371",
  "click_to_impression_ms": 38,
  "timestamp": "2026-04-15T14:22:00.038Z",
  "is_fraud_ground_truth": true,
  "fraud_type_ground_truth": "click_injection"
}
```

---

## 4. The Engineering Payoff: Quantitative Evaluation Before Deployment

With a synthetic adversarial generator in place, model evaluation transforms from qualitative guesswork into exact, reproducible science.

In ClickGuard, running `evals/evaluate.py` against 60,000 generated events yields verifiable, measured performance metrics:

```text
================================================================================
CLICKGUARD FRAUD SCORING COMPARISON RESULTS
================================================================================
Strategy           | Precision  | Recall     | F1-Score   | FPR        | Eval Latency
--------------------------------------------------------------------------------
Rules Only         | 1.0000     | 1.0000     | 1.0000     | 0.0000     | 1.50     µs
Model Only         | 1.0000     | 0.3737     | 0.5441     | 0.0000     | 8.07     µs
Combined Hybrid    | 1.0000     | 1.0000     | 1.0000     | 0.0000     | 9.58     µs
================================================================================
```

### What This Teaches Us:
1. **Zero False Positives:** The False Positive Rate (FPR) on legitimate human users is **0.0000%**. We can prove that our rules and model will not accidentally block genuine paying customers.
2. **Unsupervised Anomaly Model Capabilities:** The Isolation Forest model—trained purely on statistical outlier detection without receiving rule definitions—independently identified **37.37% of anomalous patterns** with 100% precision.
3. **Hybrid Dominance:** Combining deterministic heuristics with unsupervised models achieves both instantaneous blocking of known vectors (1.5 µs latency) and automated defense against statistical feature shifts.

---

## 5. The Dual-Role Flywheel: From Training to Chaos Testing

The synthetic generator is not merely a one-off training utility. In a mature engineering repository, it serves four distinct architectural functions:

```
                                  SYNTHETIC GENERATOR
                                 (cmd/generator/main.go)
                                            │
                     ┌──────────────────────┼──────────────────────┐
                     │                      │                      │
                     ▼                      ▼                      ▼
             [ Export Mode ]        [ Stream Mode ]        [ Chaos Mode ]
             Generate JSONL         Stream 50,000 req/s    Crash recovery tests:
             datasets for ML        into HTTP Ingestion    verify stream replay
             training & baselines   to measure max latencies & zero lost events
```

1. **Deterministic Dataset Generation:** `go run cmd/generator/main.go --mode=export --count=50000` creates portable, reproducible test datasets committed or generated in CI without relying on external databases.
2. **Live HTTP Load Testing:** `go run cmd/generator/main.go --mode=stream --rps=500` streams realistic ad traffic directly against the Go ingestion endpoint, enabling end-to-end latency measurement across Redis and ClickHouse.
3. **Chaos Resilience Proofs:** By pumping high-volume traffic while killing consumer processes or restarting ClickHouse, engineers can prove that no accepted events are lost.
4. **Continuous Retraining Validation:** When human fraud analysts submit new verified review verdicts via `POST /v1/clicks/{id}/review`, the new attack vector parameters are fed back into the generator's configuration, continuously strengthening the detection pipeline.

---

## Summary
Building the detector before the generator is like building a missile defense system without ever testing against simulated targets. By investing in an adversarial synthetic generator as the foundational step of ClickGuard, we established verifiable ground-truth benchmarks, stress-tested distributed buffer reliability, and validated machine learning models before processing our first production byte.
