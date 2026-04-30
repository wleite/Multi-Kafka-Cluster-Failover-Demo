# 🚀 Confluent Gateway – Demo de Failover Multi-Cluster

[Read in English](README.md)

Demonstração de alternância de clientes com **zero-downtime** entre dois clusters Confluent Cloud usando um proxy local [Confluent Cloud Gateway](https://docs.confluent.io/cloud/current/cp-component/gateway/overview.html).

```mermaid
graph LR
    subgraph Clients
        P[Producer]
        C[Consumer]
    end

    GW["Confluent Gateway (Docker)<br/>:19092"]

    subgraph "Confluent Cloud"
        CA["Cluster A (AWS)"]
        CB["Cluster B (Azure)"]
    end

    P --> GW
    C <--> GW
    GW -. Failover .-> CA
    GW -. Failover .-> CB
```

Os clientes conectam-se ao `localhost:19092` (PLAINTEXT). O gateway termina o TLS e autentica-se em qualquer cluster Confluent Cloud para o qual a rota esteja apontando. A alternância é uma **mudança de uma linha no YAML + SIGHUP** — os clientes nunca desconectam.

---

## 📋 Pré-requisitos

| Ferramenta | Versão | Propósito |
|---|---|---|
| **Docker** | ≥ 24.x | Executar o container do gateway |
| **Docker Compose** | ≥ 2.x | Orquestrar serviços |
| **Python** | ≥ 3.10 | Scripts de produtor e consumidor |
| **pip** | ≥ 22.x | Instalar pacotes Python |
| **Confluent Cloud** | — | Dois clusters Kafka com chaves de API |

> [!IMPORTANT]
> Você precisa de **dois** clusters Kafka no Confluent Cloud, cada um com sua própria Chave e Segredo de API. Ambos os clusters devem ter um tópico chamado `bank-transactions` criado **antes** de executar a demo.

---

## 🗂 Estrutura do Projeto

```
.
├── docker-compose.yaml   # Definição do container do Gateway
├── gateway.yaml          # Configuração de roteamento do Gateway (dois clusters)
├── producer.py           # Produtor contínuo de transações bancárias
├── consumer.py           # Consumidor contínuo de transações bancárias
├── setup.sh              # Assistente de configuração interativo (credenciais)
├── failover.sh           # Script de failover de um comando
├── requirements.txt      # Dependências Python
├── .env.example          # Modelo de variáveis de ambiente
├── .gitignore            # Ignora .env, .venv, __pycache__
└── README.md             # Este arquivo
```

---

## ⚡ Início Rápido

### Opção A — Configuração Interativa (recomendado)

O assistente de configuração solicita todas as credenciais passo a passo:

```bash
chmod +x setup.sh failover.sh
./setup.sh
```

### Opção B — Configuração Manual

1. Copie o arquivo de exemplo de ambiente e preencha seus valores:

```bash
cp .env.example .env
```

2. Edite o `.env` com suas credenciais reais:

```dotenv
CLUSTER_A_BOOTSTRAP_URL=pkc-xxxxx.us-west-2.aws.confluent.cloud:9092
CLUSTER_A_API_KEY=XXXXXXXXXXXXXXXX
CLUSTER_A_API_SECRET=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx

CLUSTER_B_BOOTSTRAP_URL=pkc-yyyyy.us-east-1.aws.confluent.cloud:9092
CLUSTER_B_API_KEY=YYYYYYYYYYYYYYYY
CLUSTER_B_API_SECRET=yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy
```

3. Edite o `gateway.yaml` e substitua os valores `<PLACEHOLDER>` por suas credenciais do `.env`.

---

## 🐍 Configuração do Ambiente Python

```bash
# 1. Criar um ambiente virtual
python3 -m venv .gateway-demo-env

# 2. Ativá-lo
source .gateway-demo-env/bin/activate          # macOS / Linux
# .gateway-demo-env\Scripts\activate           # Windows (PowerShell)

# 3. Instalar dependências
pip install -r requirements.txt
```

---

## 🐳 Passo 1 — Iniciar o Gateway

```bash
docker compose up -d
```

Verifique se o gateway está saudável:

```bash
docker compose ps
docker logs confluent-gateway --tail 20
```

Você deve ver o gateway escutando na porta `19092`.

---

## 🏦 Passo 2 — Executar o Produtor (Terminal 1)

```bash
source .gateway-demo-env/bin/activate
python producer.py
```

O produtor gerará transações bancárias realistas e as enviará através de `localhost:19092` continuamente (1 msg/seg). Um painel ao vivo mostra as estatísticas.

---

## 📥 Passo 3 — Executar o Consumidor (Terminal 2)

```bash
source .gateway-demo-env/bin/activate
python consumer.py
```

O consumidor lê do tópico `bank-transactions` e renderiza uma tabela rolável das transações recentes.

---

## 🔄 Passo 4 — Disparar o Failover (Terminal 3)

Enquanto o produtor e o consumidor estão em execução:

```bash
./failover.sh
```

Isso irá:
1. Detectar o cluster atualmente ativo (ex: `cluster-a`)
2. Atualizar o `gateway.yaml` para rotear para o outro cluster (`cluster-b`)
3. Enviar `SIGHUP` para o container do gateway para um **hot-reload**

Você também pode especificar um alvo explicitamente:

```bash
./failover.sh cluster-b   # Alternar para o Cluster B
./failover.sh cluster-a   # Alternar de volta para o Cluster A
```

> [!TIP]
> Observe os terminais do produtor e do consumidor — eles devem continuar funcionando sem qualquer desconexão ou erro. O gateway lida com a reconexão de forma transparente.

---

## 🧪 Verificando o Zero-Downtime

1. **Produtor**: Confirme que nenhum erro de `Delivery failed` aparece durante a troca.
2. **Consumidor**: As mensagens continuam a fluir (pode haver uma breve pausa de 1-2s).
3. **Logs do Gateway**: `docker logs confluent-gateway --tail 50` deve mostrar o evento de recarga de configuração.

---

## 📝 Como Funciona

| Componente | Papel |
|---|---|
| `gateway.yaml` → `streamingDomains` | Define as conexões para ambos os clusters Confluent Cloud |
| `gateway.yaml` → `routes` | Uma única rota em `localhost:19092` apontando para **um** domínio |
| `failover.sh` | Edita o campo `streamingDomain` da rota e sinaliza o container |
| `SIGHUP` | Informa ao gateway para ler novamente o `gateway.yaml` sem reiniciar |

O gateway mantém as conexões TCP dos clientes enquanto troca o cluster Kafka de destino em segundo plano.

---

## 🛑 Limpeza

```bash
# Parar o gateway
docker compose down

# Desativar o venv
deactivate
```

---

## 📄 Licença

Esta demonstração é fornecida "como está" para fins educacionais.
