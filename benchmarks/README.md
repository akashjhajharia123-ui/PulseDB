# Benchmarks
`locust -f benchmarks/scenarios/locustfile.py --host http://localhost:8000` measures API
acceptance throughput only. End-to-end correctness under failure is measured by
`evals/chaos.py`, whose committed report is in `evals/reports/`.
