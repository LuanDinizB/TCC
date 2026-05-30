# Arquitetura Híbrida de Mensageria com Kafka e RabbitMQ

Este repositório contém o protótipo desenvolvido para o Trabalho de Conclusão de Curso I do curso de Engenharia da Computação do CEFET-MG Campus Timóteo.

O objetivo do protótipo é demonstrar uma arquitetura híbrida de mensageria com roteamento inteligente entre Apache Kafka e RabbitMQ para sistemas distribuídos baseados em microsserviços.

A aplicação recebe mensagens por meio de uma API HTTP, encaminha essas mensagens para um serviço roteador e, a partir de critérios como tipo, prioridade, tamanho do payload e volume recente, decide se a mensagem será enviada ao Kafka ou ao RabbitMQ.

---

## Visão geral da arquitetura

A arquitetura do protótipo é composta pelos seguintes elementos:

```txt
Cliente / Produtor
        |
        v
API HTTP
        |
        v
Serviço Roteador
        |
        +------------------> Apache Kafka -----> Kafka Consumer
        |
        +------------------> RabbitMQ ---------> Rabbit Worker

Workers / Serviços
        |
        v
Métricas
        |
        v
Prometheus
        |
        v
Grafana
```

---

## Componentes

### API HTTP

Responsável por receber requisições externas e encaminhá-las ao serviço roteador.

Porta padrão:

```txt
3000
```

Endpoint principal:

```txt
POST /message
```

---

### Router

Responsável por analisar as mensagens recebidas e decidir para qual broker elas devem ser enviadas.

Critérios iniciais de roteamento:

- tipo da mensagem;
- prioridade;
- tamanho do payload;
- volume recente de mensagens.

Porta padrão:

```txt
3001
```

---

### Apache Kafka

Utilizado para mensagens com perfil de evento contínuo, alto volume, streaming, logs ou necessidade de retenção.

No protótipo, mensagens do tipo:

```txt
event_stream
```

são direcionadas ao Kafka.

---

### RabbitMQ

Utilizado para mensagens com perfil de tarefa assíncrona, comandos, mensagens críticas ou necessidade de controle mais direto de entrega.

No protótipo, mensagens com prioridade:

```txt
high
```

são direcionadas ao RabbitMQ.

---

### Kafka Consumer

Worker responsável por consumir e processar mensagens direcionadas ao Kafka.

Porta de métricas:

```txt
3002
```

---

### Rabbit Worker

Worker responsável por consumir e processar mensagens direcionadas ao RabbitMQ.

Porta de métricas:

```txt
3003
```

---

### Prometheus

Responsável pela coleta de métricas expostas pelos serviços do protótipo.

Porta padrão:

```txt
9090
```

---

### Grafana

Responsável pela visualização das métricas coletadas pelo Prometheus.

Porta padrão:

```txt
3005
```

Credenciais padrão:

```txt
Usuário: admin
Senha: admin
```

---

### Kafka UI

Interface utilizada para inspecionar tópicos, mensagens e consumidores do Kafka.

Porta padrão:

```txt
8080
```

---

### RabbitMQ Management

Interface utilizada para inspecionar filas, exchanges, conexões e mensagens do RabbitMQ.

Porta padrão:

```txt
15672
```

Credenciais padrão:

```txt
Usuário: guest
Senha: guest
```

---

## Estrutura do projeto

```txt
tcc-messaging/
|-- api/
|-- router/
|-- kafka-consumer/
|-- rabbit-worker/
|-- prometheus/
|   `-- prometheus.yml
|-- grafana/
|   `-- provisioning/
|-- examples/
|   |-- kafka-message.json
|   `-- rabbitmq-message.json
|-- scripts/
|   |-- test-kafka.sh
|   `-- test-rabbitmq.sh
|-- docker-compose.yml
`-- README.md
```

---

## Requisitos

Para executar o protótipo, é necessário ter instalado:

- Docker;
- Docker Compose.

Verifique as versões instaladas com:

```bash
docker --version
docker compose version
```

---

## Como executar

Clone o repositório:

```bash
git clone <url-do-repositorio>
cd tcc-messaging
```

Suba o ambiente:

```bash
docker compose up --build
```

Para executar em segundo plano:

```bash
docker compose up --build -d
```

Verifique se os containers estão em execução:

```bash
docker ps
```

Containers esperados:

```txt
tcc-api
tcc-router
tcc-kafka
tcc-zookeeper
tcc-rabbitmq
tcc-kafka-consumer
tcc-rabbit-worker
tcc-prometheus
tcc-grafana
tcc-kafka-ui
```

---

## Como parar o ambiente

Para parar os containers:

```bash
docker compose down
```

Para parar e remover volumes:

```bash
docker compose down -v
```

---

## Endpoints principais

### Verificar saúde da API

```bash
curl http://localhost:3000/health
```

Resposta esperada:

```json
{
  "status": "ok"
}
```

---

### Enviar mensagem

```txt
POST http://localhost:3000/message
```

Formato geral da mensagem:

```json
{
  "type": "event_stream",
  "priority": "normal",
  "payload": {
    "msg": "mensagem de teste"
  }
}
```

---

## Teste com mensagem para Kafka

Mensagens do tipo `event_stream` devem ser roteadas para o Kafka.

```bash
curl -X POST http://localhost:3000/message \
  -H "Content-Type: application/json" \
  -d '{
    "type": "event_stream",
    "priority": "normal",
    "payload": {
      "msg": "teste kafka"
    }
  }'
```

Resposta esperada:

```json
{
  "accepted": true,
  "routedTo": "kafka",
  "reason": "streaming_event",
  "size": 158,
  "rateInWindow": 1
}
```

---

## Teste com mensagem para RabbitMQ

Mensagens com prioridade `high` devem ser roteadas para o RabbitMQ.

```bash
curl -X POST http://localhost:3000/message \
  -H "Content-Type: application/json" \
  -d '{
    "type": "task",
    "priority": "high",
    "payload": {
      "msg": "teste rabbit"
    }
  }'
```

Resposta esperada:

```json
{
  "accepted": true,
  "routedTo": "rabbitmq",
  "reason": "high_priority_task",
  "size": 145,
  "rateInWindow": 1
}
```

O valor de `size` pode variar conforme o conteúdo da mensagem enviada.

---

## Critérios iniciais de roteamento

A lógica inicial de decisão do roteador é baseada em regras heurísticas:

```js
function chooseBroker(message) {
  if (message.type === "event_stream") return "kafka";
  if (message.priority === "high") return "rabbitmq";
  if (JSON.stringify(message).length > 10000) return "kafka";
  return "rabbitmq";
}
```

Resumo dos critérios:

| Critério | Broker escolhido | Justificativa |
|---|---|---|
| `type = event_stream` | Kafka | Evento contínuo ou fluxo de dados |
| `priority = high` | RabbitMQ | Mensagem crítica ou tarefa prioritária |
| Payload maior que 10.000 bytes | Kafka | Mensagem maior, associada a maior volume de dados |
| Caso padrão | RabbitMQ | Processamento assíncrono simples por fila |

---

## Interfaces de inspeção

Após subir o ambiente, as seguintes interfaces estarão disponíveis:

| Ferramenta | URL | Uso |
|---|---|---|
| API | `http://localhost:3000` | Entrada das mensagens |
| Router | `http://localhost:3001` | Serviço de roteamento |
| Kafka UI | `http://localhost:8080` | Inspeção de tópicos Kafka |
| RabbitMQ Management | `http://localhost:15672` | Inspeção de filas RabbitMQ |
| Prometheus | `http://localhost:9090` | Consulta de métricas |
| Grafana | `http://localhost:3005` | Visualização de métricas |

Credenciais:

```txt
RabbitMQ:
Usuário: guest
Senha: guest

Grafana:
Usuário: admin
Senha: admin
```

---

## Verificação dos logs

Logs do roteador:

```bash
docker logs tcc-router --tail 20
```

Logs do consumer Kafka:

```bash
docker logs tcc-kafka-consumer --tail 20
```

Logs do worker RabbitMQ:

```bash
docker logs tcc-rabbit-worker --tail 20
```

Logs da API:

```bash
docker logs tcc-api --tail 20
```

---

## Métricas previstas

O protótipo foi preparado para servir como base para a coleta e análise de métricas no TCC II.

As principais métricas previstas são:

- quantidade total de mensagens recebidas pela API;
- quantidade de mensagens roteadas para Kafka;
- quantidade de mensagens roteadas para RabbitMQ;
- latência de roteamento;
- tempo de processamento dos workers;
- throughput, em mensagens processadas por segundo;
- mensagens processadas com sucesso;
- mensagens com erro;
- uso de CPU dos containers;
- uso de memória dos containers.

---

## Cenários de teste previstos

### Cenário 1 — Eventos contínuos

Objetivo:

```txt
Simular mensagens com perfil de streaming, logs ou analytics.
```

Comportamento esperado:

```txt
As mensagens devem ser roteadas para o Kafka.
```

Exemplo:

```json
{
  "type": "event_stream",
  "priority": "normal",
  "payload": {
    "event": "user_click",
    "page": "/home"
  }
}
```

---

### Cenário 2 — Tarefas prioritárias

Objetivo:

```txt
Simular comandos, tarefas operacionais ou mensagens críticas.
```

Comportamento esperado:

```txt
As mensagens devem ser roteadas para o RabbitMQ.
```

Exemplo:

```json
{
  "type": "task",
  "priority": "high",
  "payload": {
    "operation": "process_payment",
    "orderId": "12345"
  }
}
```

---

### Cenário 3 — Payload elevado

Objetivo:

```txt
Simular mensagens maiores, associadas a maior volume de dados.
```

Comportamento esperado:

```txt
As mensagens devem ser roteadas para o Kafka.
```

---

### Cenário 4 — Carga mista

Objetivo:

```txt
Simular um ambiente com mensagens de diferentes perfis.
```

Comportamento esperado:

```txt
O roteador deve distribuir as mensagens entre Kafka e RabbitMQ conforme os critérios definidos.
```

---

## Scripts de teste sugeridos

### `scripts/test-kafka.sh`

```bash
#!/bin/bash

curl -X POST http://localhost:3000/message \
  -H "Content-Type: application/json" \
  -d '{
    "type": "event_stream",
    "priority": "normal",
    "payload": {
      "msg": "teste kafka via script"
    }
  }'
```

---

### `scripts/test-rabbitmq.sh`

```bash
#!/bin/bash

curl -X POST http://localhost:3000/message \
  -H "Content-Type: application/json" \
  -d '{
    "type": "task",
    "priority": "high",
    "payload": {
      "msg": "teste rabbitmq via script"
    }
  }'
```

Para dar permissão de execução:

```bash
chmod +x scripts/test-kafka.sh
chmod +x scripts/test-rabbitmq.sh
```

Para executar:

```bash
./scripts/test-kafka.sh
./scripts/test-rabbitmq.sh
```

---

## Exemplos de mensagens

### `examples/kafka-message.json`

```json
{
  "type": "event_stream",
  "priority": "normal",
  "payload": {
    "event": "page_view",
    "userId": "user-001",
    "page": "/dashboard"
  }
}
```

---

### `examples/rabbitmq-message.json`

```json
{
  "type": "task",
  "priority": "high",
  "payload": {
    "operation": "send_email",
    "userId": "user-001",
    "template": "welcome"
  }
}
```

---

## Possíveis problemas

### API não responde em `localhost:3000`

Verifique se o container está rodando:

```bash
docker ps
```

Verifique os logs:

```bash
docker logs tcc-api --tail 50
```

---

### Kafka demora a iniciar

O Kafka pode levar alguns segundos para inicializar completamente. Aguarde e confira:

```bash
docker logs tcc-kafka --tail 50
```

Também é possível verificar o Kafka UI:

```txt
http://localhost:8080
```

---

### RabbitMQ não conecta

Verifique se o RabbitMQ está saudável:

```bash
docker ps
```

Acesse:

```txt
http://localhost:15672
```

Credenciais:

```txt
guest / guest
```

---

### Prometheus não mostra todos os targets

Acesse:

```txt
http://localhost:9090/targets
```

Confira se os serviços estão como:

```txt
UP
```

Caso algum serviço apareça como `DOWN`, verifique se o container correspondente está rodando e se a porta de métricas está correta.

---

## Status do protótipo

Este protótipo representa a versão inicial desenvolvida no TCC I.

Nesta etapa, o objetivo principal é:

- validar a integração entre API, roteador, Kafka e RabbitMQ;
- demonstrar o funcionamento básico dos workers;
- expor métricas iniciais;
- preparar uma base para testes controlados no TCC II.

A avaliação experimental completa, com testes de carga, repetição de cenários, análise estatística e comparação de resultados, está prevista para o TCC II.

---

## Autor

Luan Diniz Barreiros

Curso de Engenharia da Computação  
CEFET-MG Campus Timóteo

Orientador: Prof. Lucas Pantuza

---

## Licença

Este projeto foi desenvolvido para fins acadêmicos como parte do Trabalho de Conclusão de Curso I.
