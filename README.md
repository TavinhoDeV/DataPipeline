# ⚡ Data Pipeline — Microserviço com RabbitMQ

Solução de **pipeline de processamento de dados** em C# + .NET 8 usando **RabbitMQ** como message broker. Dados fluem por 3 estágios independentes: **Validação → Enriquecimento → Persistência**, processados em paralelo por Workers assíncronos.

---

## 🏗️ Arquitetura

```
[Producer]
    │
    │ publica mensagens brutas
    ▼
┌─────────────────┐
│  pipeline.raw   │ ← fila RabbitMQ
└────────┬────────┘
         │
    [ValidationWorker]  ← Estágio 1
         │ valida JSON, verifica campos
         ├──── erro ──► pipeline.dead-letter
         │
┌─────────────────────┐
│  pipeline.validated  │
└──────────┬──────────┘
           │
      [EnrichmentWorker]  ← Estágio 2
           │ adiciona metadados, converte unidades, classifica
           │
┌──────────────────────┐
│  pipeline.enriched   │
└──────────┬───────────┘
           │
       [SinkWorker]  ← Estágio 3
           │ persiste no SQLite, calcula latência total
           ▼
       [SQLite DB]
```

---

## ✨ Funcionalidades

- 📤 **Producer** publica dados simulados de sensores e APIs a cada N segundos
- ✅ **ValidationWorker** valida e deserializa o payload JSON
- 🔷 **EnrichmentWorker** enriquece dados (conversão de unidades, alertas, categorias)
- 💾 **SinkWorker** persiste resultado final e exibe latência total do pipeline
- ☠️ **Dead-letter queue** para mensagens inválidas
- 🔄 **Reconexão automática** ao RabbitMQ
- 📊 **Logs estruturados** com Serilog

---

## 🚀 Tecnologias

| Tecnologia | Uso |
|---|---|
| .NET 8 Worker Service | Workers assíncronos |
| RabbitMQ.Client | Mensageria |
| Entity Framework Core + SQLite | Persistência |
| Serilog | Logs estruturados |
| Docker Compose | Infraestrutura local |
| xUnit + FluentAssertions | Testes |

---

## 📦 Pré-requisitos

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)

---

## ▶️ Como rodar

### 1. Suba o RabbitMQ com Docker

```bash
docker-compose up -d
```

Acesse o painel em: **http://localhost:15672** (guest/guest)

### 2. Terminal 1 — Consumer (processa os dados)

```bash
cd DataPipeline.Consumer
dotnet run
```

### 3. Terminal 2 — Producer (gera os dados)

```bash
cd DataPipeline.Producer
dotnet run
```

Você verá os dados fluindo pelos 3 estágios em tempo real nos logs.

---

## ✅ Testes

```bash
cd DataPipeline.Tests
dotnet test
```

---

## ⚙️ Configuração

Em `appsettings.json` de cada projeto:

```json
{
  "RabbitMQ": { "Host": "localhost" },
  "Producer": {
    "IntervalSeconds": 5,
    "BatchSize": 3
  }
}
```

---

## 🗂️ Estrutura

```
data-pipeline/
├── DataPipeline.Shared/         → Contratos (mensagens, filas, conexão)
├── DataPipeline.Producer/       → Gera dados e publica na fila
├── DataPipeline.Consumer/
│   ├── Workers/
│   │   ├── ValidationWorker.cs  → Estágio 1
│   │   ├── EnrichmentWorker.cs  → Estágio 2
│   │   └── SinkWorker.cs        → Estágio 3
│   ├── Services/
│   │   ├── ValidationService.cs
│   │   └── EnrichmentService.cs
│   └── Data/PipelineDbContext.cs
├── DataPipeline.Tests/          → 14 testes unitários
├── docker-compose.yml
└── DataPipeline.sln
```

---

## 📄 Licença

MIT License
