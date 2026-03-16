# ⚙️ LLM Microservices Template

> **Production-ready Python microservices architecture for LLM-powered applications.**  
> Multi-service stack with async FastAPI, Kafka event bus, Redis caching, JWT auth, and full observability. One `docker-compose up` deploys the entire platform.

[![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-green.svg)](https://fastapi.tiangolo.com)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://docker.com)
[![Kafka](https://img.shields.io/badge/Kafka-7.6-black.svg)](https://kafka.apache.org)

---

## 🏗️ Architecture

```
Client (React / Mobile / API Consumer)
              │
              │ HTTPS + JWT Bearer Token
              ▼
┌─────────────────────────────────┐
│         API Gateway             │
│  • JWT validation               │
│  • Rate limiting (60 req/min)   │
│  • Request routing              │
│  • TLS termination              │
└──────┬──────────────────┬───────┘
       │                  │
       ▼                  ▼
┌────────────┐    ┌────────────────┐
│  Inference │    │   RAG Service  │
│  Service   │    │                │
│            │    │ • Ingest docs  │
│ • OpenAI   │    │ • Vector search│
│ • Anthropic│    │ • Reranking    │
│ • Azure OAI│    │ • Grounded QA  │
│            │    │                │
│ Redis Cache│    │ FAISS/Pinecone │
└─────┬──────┘    └──────┬─────────┘
      │                  │
      └────────┬──────────┘
               │ Kafka Events
               ▼
┌──────────────────────────────────┐
│         Kafka Event Bus          │
│  Topics:                         │
│  • llm.inference.events          │
│  • rag.query.events              │
│  • audit.compliance.events       │
└──────────────┬───────────────────┘
               │
       ┌───────┴───────┐
       ▼               ▼
┌────────────┐  ┌────────────────┐
│  MongoDB   │  │  Prometheus    │
│ Audit Logs │  │  + Grafana     │
└────────────┘  └────────────────┘
```

---

## 🚀 Quick Start

```bash
git clone https://github.com/arshadshaikk/llm-microservices-template
cd llm-microservices-template

cp .env.example .env
# Add OPENAI_API_KEY and SECRET_KEY to .env

docker-compose up --build
```

Services available at:
| Service | URL |
|---------|-----|
| API Gateway | http://localhost:8000 |
| Inference Service | http://localhost:8001 |
| RAG Service | http://localhost:8002 |
| Grafana Dashboard | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Kafka UI | http://localhost:8080 |

---

## 📡 API Examples

### LLM Completion
```bash
curl -X POST http://localhost:8000/v1/completions \
  -H "Authorization: Bearer <jwt_token>" \
  -H "Content-Type: application/json" \
  -d '{
    "messages": [
      {"role": "system", "content": "You are a helpful assistant."},
      {"role": "user", "content": "Explain RAG in one paragraph."}
    ],
    "model": "gpt-4o",
    "temperature": 0.7,
    "max_tokens": 256
  }'
```

### Streaming Completion
```bash
curl -N -X POST http://localhost:8000/v1/completions/stream \
  -H "Authorization: Bearer <jwt_token>" \
  -H "Content-Type: application/json" \
  -d '{"messages": [{"role": "user", "content": "Tell me a story"}]}'
```

---

## 🔧 Services

| Service | Port | Responsibility |
|---------|------|----------------|
| `gateway` | 8000 | Auth, routing, rate limiting |
| `inference` | 8001 | LLM completions + streaming |
| `rag` | 8002 | Document ingestion + querying |
| `redis` | 6379 | Response cache + session store |
| `kafka` | 9092 | Async event streaming |
| `mongodb` | 27017 | Audit logs + persistence |
| `prometheus` | 9090 | Metrics collection |
| `grafana` | 3000 | Metrics visualization |

---

## 🔒 Security Architecture

- **JWT RS256** — asymmetric key signing, rotate keys without redeployment
- **RBAC** — role claims in JWT control endpoint access
- **Rate Limiting** — per-user rate limits enforced at gateway
- **TLS** — all external traffic encrypted; internal service mesh via mTLS
- **Secrets Management** — env vars + AWS Secrets Manager integration
- **Input Validation** — Pydantic models on all request bodies
- **Audit Logging** — every LLM call logged to MongoDB with user attribution

---

## 📊 Observability

Pre-built Grafana dashboards included:
- **LLM Dashboard** — token usage, latency percentiles, error rates, cost tracking
- **RAG Dashboard** — retrieval scores, chunk hit rates, ingestion throughput
- **Infrastructure** — service health, Redis hit rate, Kafka lag, pod resource usage

---

## 📁 Project Structure

```
llm-microservices-template/
├── services/
│   ├── gateway/          # API Gateway (FastAPI)
│   ├── inference/        # LLM Inference Service
│   └── rag/              # RAG Service
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/dashboards/
├── k8s/                  # Kubernetes manifests
│   ├── deployments/
│   ├── services/
│   └── ingress.yml
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## ☸️ Kubernetes Deployment

```bash
kubectl apply -f k8s/
kubectl get pods -n llm-platform
```

---

## 👤 Author

**Arshad Shaik** — Senior Python / GenAI Developer  
📧 arshadshaikk01@gmail.com | 🔗 [LinkedIn](https://linkedin.com/in/arshadshaikk)
