# Sentinel

### Distributed Predictive Infrastructure Analytics

![Status](https://img.shields.io/badge/status-in_development-orange)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![License](https://img.shields.io/badge/license-Apache_2.0-green)
![Deployment](https://img.shields.io/badge/deployment-local_first-blue)

## Overview

Sentinel is an open-source, cloud-agnostic distributed data
engineering platform designed for large-scale infrastructure
telemetry processing, statistical modelling, and predictive
resource allocation.

The project investigates the intersection of distributed systems,
data engineering, statistical inference, and computational
optimisation through a reproducible, locally deployable architecture.

Its primary objective is to develop a system capable of processing
high-volume data streams while anticipating computational demand
and adapting resource allocation accordingly.

## Core Objectives

- Distributed real-time and batch data processing.
- Scalable and fault-tolerant event ingestion.
- Transactional lakehouse architecture.
- Distributed statistical modelling and forecasting.
- Uncertainty-aware predictive resource allocation.
- Infrastructure anomaly and change-point detection.
- Reproducible computational benchmarking.
- Cloud-independent deployment.

## Proposed System Architecture

```mermaid
flowchart TD
    A[Infrastructure Telemetry] --> B[Apache Kafka]
    B --> C[Apache Flink]
    C --> D[Apache Iceberg]
    D --> E[Apache Spark]
    D --> F[Trino]
    E --> G[Statistical Modelling]
    G --> H[Uncertainty Quantification]
    H --> I[Predictive Resource Allocation]
    F --> J[Analytical Serving]
    I --> K[Monitoring and Observability]
    J --> K
    K -. Feedback Loop .-> I
```

## Planned Technology Stack

| Layer | Technology |
|---|---|
| Programming | Python, SQL |
| Event Ingestion | Apache Kafka |
| Stream Processing | Apache Flink |
| Distributed Computing | Apache Spark |
| Data Lakehouse | Apache Iceberg, Parquet |
| Distributed Query Engine | Trino |
| Statistical Modelling | PySpark, Spark MLlib |
| Workflow Orchestration | Apache Airflow |
| Containerisation | Docker |
| Cluster Management | Kubernetes |
| Infrastructure as Code | Terraform |
| Observability | OpenTelemetry, Prometheus, Grafana |
| Experiment Tracking | MLflow |
| Testing | Pytest |
| Continuous Integration | GitHub Actions |

## Research

### Uncertainty-Aware Predictive Resource Allocation
in Distributed Stream Processing Systems

The central research question is:

> Can uncertainty-aware statistical forecasting improve
> computational resource allocation in distributed stream
> processing systems compared with conventional reactive
> autoscaling mechanisms?

The proposed methodology will compare three resource
allocation strategies:

1. Static resource allocation.
2. Reactive resource allocation.
3. Uncertainty-aware predictive resource allocation.

### Statistical Methods

- Time-series forecasting
- Adaptive conformal prediction
- Change-point detection
- Extreme value theory
- Online statistical learning

### Evaluation Metrics

| Category | Metrics |
|---|---|
| Scalability | Speedup, parallel efficiency |
| Performance | Throughput, p95 and p99 latency |
| Reliability | Recovery time, event loss, duplication |
| Efficiency | CPU, memory, resource consumption |
| Forecasting | MAE, RMSE |
| Uncertainty | Empirical coverage, interval width |

## Engineering Principles

- Reproducibility
- Fault tolerance
- Data integrity
- Horizontal scalability
- Modular architecture
- Statistical rigour
- Infrastructure independence
- Open-source development

## Development Roadmap

- [ ] Phase I: Repository foundation
- [ ] Phase II: Telemetry generation and ingestion
- [ ] Phase III: Distributed stream processing
- [ ] Phase IV: Lakehouse architecture
- [ ] Phase V: Distributed analytics
- [ ] Phase VI: Statistical modelling
- [ ] Phase VII: Predictive resource allocation
- [ ] Phase VIII: Fault tolerance and observability
- [ ] Phase IX: Benchmarking and research
- [ ] Phase X: Documentation and stable release

## Deployment Philosophy

Sentinel follows a local-first deployment strategy.
The platform is intended to operate without paid cloud
services or proprietary cloud dependencies.

## Project Status

Sentinel is currently in its initial development phase.

The architecture, statistical methods, and research objectives
described in this document represent the proposed system design.
Performance claims will be published only after reproducible
experimental validation.

## License

Licensed under the Apache License, Version 2.0.

See [LICENSE](LICENSE) for details.
