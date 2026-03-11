# Clash Meta Tracker

Plataforma de análise de meta do Clash Royale, construída com uma arquitetura de dados em camadas (Lakehouse) e uma interface web para visualização.

## Visão Geral

O projeto coleta dados da API oficial do Clash Royale (batalhas, cartas, rankings), os processa em um pipeline de dados e os expõe via API web para consumo de uma interface interativa.

```
API Clash Royale
      │
      ▼
┌─────────────────────────────────────────────┐
│             data-pipeline (Dagster)         │
│                                             │
│  Bronze (raw) → Silver (clean) → Gold (agg) │
│      MinIO            MinIO       PostgreSQL │
└─────────────────────────────────────────────┘
      │
      ▼
┌─────────────┐     ┌─────────────┐
│  web-api    │────▶│  web-app    │
│  (NestJS)   │     │  (Next.js)  │
└─────────────┘     └─────────────┘
```

## Estrutura do Repositório

```
clash-meta-tracker/
├── data-pipeline/   # Pipeline de dados com Dagster (Python)
├── infra/           # Docker Compose com serviços de infraestrutura
├── web-api/         # API REST (NestJS)
└── web-app/         # Interface web (Next.js)
```

## Requisitos

- Python 3.14+
- [uv](https://docs.astral.sh/uv/) (gerenciador de pacotes Python)
- Docker e Docker Compose
- Node.js 20+

## Início Rápido

### 1. Subir a infraestrutura

```bash
cd infra
docker compose up -d
```

Serviços disponíveis:
- **MinIO** (Lakehouse): `http://localhost:9001` — UI de objetos
- **PostgreSQL**: `localhost:5432` — banco analítico (camada Gold)

### 2. Configurar o data-pipeline

```bash
cd data-pipeline
cp .env.example .env  # preencha com sua chave da API Clash Royale
uv sync
uv run dagster dev
```

### 3. API e App (em breve)

```bash
# web-api
cd web-api && npm install && npm run start:dev

# web-app
cd web-app && npm install && npm run dev
```

## Variáveis de Ambiente

Crie um arquivo `.env` em `data-pipeline/` com base no `.env.example`:

| Variável              | Descrição                            |
|-----------------------|--------------------------------------|
| `CLASH_ROYALE_API_KEY`| Token da API oficial da Supercell    |
| `MINIO_ENDPOINT`      | Endpoint do MinIO (padrão: localhost)|
| `MINIO_ACCESS_KEY`    | Usuário do MinIO                     |
| `MINIO_SECRET_KEY`    | Senha do MinIO                       |
