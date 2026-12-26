# Payment & Settlement Analytics Platform on AWS

A serverless Data Lakehouse on AWS for multi-channel payment processing, fee accounting, and settlement reconciliation — built with **Amazon S3, AWS Glue (PySpark), Glue Data Catalog, Amazon Athena, AWS Step Functions, and Amazon EventBridge**.

## Overview

This platform ingests heterogeneous payment events (**Card**, **Bank Transfer**, **E-Wallet**), fee events, and settlement events from S3 alongside a `merchant_master` table from PostgreSQL (RDS), normalizes them into a unified Silver/Gold Parquet lakehouse, enforces automated Data Quality & settlement reconciliation checks, and serves Finance/BI metrics via Amazon Athena.

## Architecture

```text
Sources (PostgreSQL + S3 Raw JSONL)
   │
   ├──► AWS Glue JDBC Job (VPC/SSL) ──► S3 Reference (merchant_master snapshot)
   │
   └──► AWS Glue 4.0 / PySpark Build Job (normalize, dedupe, DQ, fee pre-agg, reconciliation)
           │
           ├──► S3 Silver (Parquet, partitioned by dt)
           ├──► S3 Gold Facts & Aggregates (fact_payments, fact_fees, fact_settlements,
           │                                agg_payment_hourly, agg_fee_daily, agg_settlement_daily)
           └──► S3 Quarantine / _dq / _control (run-scoped audit artifacts)
                   │
                   ▼
        Glue Data Catalog & Amazon Athena (16 objects: tables + 6 BI views)

Orchestration: Amazon EventBridge (every 30 min) ──► AWS Step Functions (retries + failure handling)
