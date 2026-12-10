# Maré Pub/Sub

Middleware Publish/Subscribe em Go para sensores marítimos de temperatura, com protocolo binário próprio sobre TCP, entrega pelo menos uma vez, prioridade para leituras críticas, log em disco e broker reserva com promoção manual.

Projeto da disciplina Programação Distribuída (IFPB, Prof. Ruan Delgado Gomes), desenvolvido por Gabriel Pereira de Carvalho e Felipe Raimundo.

---

## 1. Requisitos para executar o projeto

O projeto pode ser executado em Linux, Windows e macOS, desde que o ambiente tenha as ferramentas necessárias.

### Requisitos gerais

- **Go 1.24 ou mais recente**, compatível com o `go.mod`.
- Git para clonar o repositório.
- Conexões TCP locais disponíveis nas portas `7000` e `7001`.

### Requisitos adicionais para macOS

Para executar os testes com o detector de condições de corrida (`-race`), instale as ferramentas de desenvolvimento da Apple:

```bash
xcode-select --install
```

O macOS pode utilizar tanto processadores Intel quanto Apple Silicon. O Go oferece suporte às duas arquiteturas.

### Conferir a instalação

Abra o Terminal e execute:

```bash
go version
git --version
```

---

## 2. Baixar e preparar o projeto

Clone o repositório:

```bash
git clone https://github.com/GabriellCarvallho/mare-pubsub.git
```

Entre na pasta:

```bash
cd mare-pubsub
```

Baixe as dependências:

```bash
go mod download
```

Verifique se o projeto compila:

```bash
go build ./...
```

Os comandos seguintes devem ser executados a partir da raiz do repositório.

---

## 3. Executar a demonstração

A demonstração utiliza cinco processos:

1. Broker principal.
2. Broker reserva.
3. Consumidor.
4. Sensor 7.
5. Sensor 8.

**Abra cinco terminais**, todos na pasta `mare-pubsub`.

### Terminal 1 — Broker principal

```bash
go run ./cmd/broker -role principal -addr :7000 -data ./dados-p
```

### Terminal 2 — Broker reserva

```bash
go run ./cmd/broker -role reserva -addr :7001 -data ./dados-r
```

### Terminal 3 — Consumidor

```bash
go run ./examples/consumer -brokers localhost:7000,localhost:7001 -client-id 100
```

O consumidor recebe as leituras dos sensores e apresenta os dados no terminal.

### Terminal 4 — Sensor 7

```bash
go run ./examples/sensor -brokers localhost:7000,localhost:7001 -sensor-id 7 -interval 1s -critical-above 29 -queue-dir ./dados-sensor-7
```

### Terminal 5 — Sensor 8

```bash
go run ./examples/sensor -brokers localhost:7000,localhost:7001 -sensor-id 8 -interval 1s -critical-above 29 -queue-dir ./dados-sensor-8
```

Os sensores simulam temperaturas variáveis e publicam uma leitura por segundo. Leituras acima de 29 °C são classificadas como críticas.

O consumidor apresenta as mensagens recebidas, identificando o sensor, a sequência e a temperatura.

Os diretórios de dados são criados automaticamente na primeira execução.

---

## 4. Demonstrar a promoção do broker reserva

Com os cinco processos em execução, é possível demonstrar o mecanismo de failover.

**Etapa 1 — Interromper o principal**

No Terminal 1, pressione `Ctrl+C` para encerrar o broker principal.

**Etapa 2 — Promover a reserva**

Abra outro terminal na raiz do projeto e execute:

```bash
go run ./cmd/broker -promote localhost:7001
```

O comando solicita a promoção da reserva para principal e apresenta a nova época.

**Etapa 3 — Observar a recuperação**

Os clientes identificam a mudança de liderança e tentam se reconectar ao broker promovido.

Durante a janela `RECOVERING`, configurada por padrão em 30 segundos, o broker prepara o atendimento após a promoção.

Depois desse período, observe o consumidor para acompanhar a retomada das entregas.

**Importante sobre a persistência e o failover:** o broker reserva não replica continuamente o WAL do principal. Ao ser promovido, inicia um novo log vazio. A fila persistente local dos sensores permite reenviar publicações que ainda não receberam `PUBLISH_ACK`. Entretanto, mensagens que já foram confirmadas pelo principal e permaneciam pendentes de entrega podem não estar disponíveis na reserva caso o disco do principal fique inacessível. Portanto, não se deve interpretar o mecanismo como replicação síncrona ou garantia de preservação de todas as mensagens em qualquer falha.

**Etapa 4 — Encerrar**

Pressione `Ctrl+C` nos terminais dos sensores, consumidor e brokers.

Os dados persistidos permanecem nos diretórios correspondentes. Para uma demonstração limpa, encerre os processos e remova os diretórios `dados-p`, `dados-r`, `dados-sensor-7` e `dados-sensor-8` antes de iniciar um novo ensaio, caso não queira reutilizar os dados anteriores.

---

## 5. Executar os testes

Na raiz do projeto, execute:

### Verificar formatação

```bash
gofmt -l .
```

Se não houver arquivos listados, os arquivos Go estão formatados.

### Análise estática

```bash
go vet ./...
```

### Todos os testes com detector de condições de corrida

```bash
go test -race ./...
```

### Testes de contrato e cenários de ponta a ponta

```bash
go test -race -v ./contracttest/cenarios
```

Os testes com `-race` exigem suporte a CGO e um compilador C compatível. No macOS, as ferramentas instaladas pelo comando `xcode-select --install` normalmente fornecem esse ambiente.

### Utilizar o Makefile (opcional)

Se o GNU Make estiver instalado, também é possível executar:

```bash
make help
make fmt-check
make vet
make test
make contract
```

O Makefile apenas reúne comandos que também podem ser executados diretamente com Go.

---

## 6. Ferramentas auxiliares e métricas

### Benchmark

Execute:

```bash
go run ./cmd/marebench
```

O programa realiza os ensaios de desempenho e apresenta métricas de processamento, vazão e latência.

### Diagnóstico do protocolo

Execute:

```bash
go run ./cmd/maredump -payload temperatura 000F01000100070000019C6AE1F1D00A96
```

O `maredump` interpreta um quadro binário informado em hexadecimal e apresenta sua estrutura decodificada.

### Relatório de métricas

Os resultados de referência estão em [`docs/metricas.md`](docs/metricas.md).

Os números abaixo foram obtidos em uma máquina específica e servem como referência experimental, não como garantia de desempenho em outros computadores.

**Máquina de referência:** Linux/amd64, 12 CPUs, Go 1.27.4, broker e clientes no mesmo processo por TCP local, log em disco com `fsync` a cada confirmação, 4 sensores e 1 assinante.

| Medida | Resultado de referência |
|---|---:|
| PUBLISH de temperatura | 17 bytes (JSON equivalente: 135 bytes) |
| Encode / Decode do PUBLISH | ~38 ns / ~25 ns (JSON: ~559 / ~737 ns) |
| Vazão com log em disco | ~410 leituras/s |
| Latência PUBLISH → PUBLISH_ACK, p50 / p95 | ~7,3 ms / ~12 ms |
| Latência sensor → assinante, p50 / p95 | ~2,2 s / ~7,3 s |
| Vazão com log em memória, sem fsync | ~30.100 leituras/s |
| Leitura crítica com consumidor lento e um sensor inundando | ~162 ms (sem a janela: ~2,4 s) |
| Queda do principal → primeira leitura nova entregue | janela RECOVERING + 1 a 2 s |

Nessa máquina, cada `fsync` leva aproximadamente 6 a 7 ms. Como os sensores publicam mais rapidamente do que o disco consegue registrar também as confirmações de entrega, as mensagens podem se acumular no broker durante o teste.

Outra configuração de referência — Linux/amd64, 2 CPUs, Go 1.24.7, `fsync` de aproximadamente 1,2 ms e quatro execuções — apresentou vazão de 2.500 a 2.800 leituras/s e latência sensor → assinante de aproximadamente 1,9 ms (p50) e 4,1 ms (p95).

Os resultados detalhados estão no relatório de métricas.

---

## 7. Arquitetura

```text
sensor
  |
  v
client.Publisher
  |
  | TCP
  v
broker principal
  |
  | TCP
  v
client.Subscriber
  |
  v
consumidor

sensor: fila local persistente em disco

broker principal: log persistente (WAL)

broker reserva: armazenamento próprio, promoção manual (PROMOTE)
```

### Organização dos pacotes

| Pacote | Responsabilidade | Autor |
|---|---|---|
| `protocol` | Quadro binário, `Encode`/`Decode`, `ReadFrame`/`WriteFrame` e vetores de teste | Gabriel |
| `cmd/maredump` | Diagnóstico e decodificação de quadros hexadecimais | Gabriel |
| `broker/topics` | Tópicos (IDs de 1 a 255), remoção e assinaturas duráveis | Gabriel |
| `broker/sched` | Fila com prioridade, rodízio por sensor e cotas | Gabriel |
| `broker/logrec` | Os nove tipos de registro do log | Gabriel |
| `broker/delivery` | Estado de cada entrega: prazo, recuo e quarentena | Gabriel |
| `broker/server` | Servidor broker: conexões, comandos, entregas, janela por assinante, log, reinício, reserva e promoção | Gabriel |
| `broker/walstore` | Integração do WAL ao broker | Gabriel |
| `cmd/broker` | Executável do broker | Gabriel |
| `client/localqueue` | Fila local persistente do sensor (10 MiB) | Felipe |
| `broker/wal` | Log em disco com CRC32, sequência, fsync e compactação | Felipe |
| `client` | Biblioteca Publisher e Subscriber, reconexão, época e reenvio | Felipe |
| `examples/sensor` e `examples/consumer` | Aplicações de exemplo | Felipe |
| `contracttest/cenarios` | Testes de ponta a ponta da Seção 9.2 | Gabriel |
| `cmd/marebench` | Medição das métricas da Seção 9.3 | Gabriel |

### Escalonamento e prioridade

Cada assinante possui uma janela de 32 entregas em voo (`Config.SendWindow`).

As demais mensagens aguardam no broker. Quando uma vaga é liberada por confirmação, vencimento de prazo ou reconexão, o escalonador seleciona a próxima mensagem seguindo a regra de até três mensagens críticas para cada mensagem normal, com rodízio entre sensores.

Essa janela permite aplicar a prioridade antes de enviar as mensagens pela conexão TCP, evitando que todas as mensagens normais sejam colocadas antecipadamente na fila FIFO do socket.

### Concorrência no broker

Cada conexão possui uma goroutine leitora, responsável por processar os pedidos em ordem, e uma goroutine escritora, responsável pelas escritas no socket.

O estado compartilhado é protegido por mutex.

Duas goroutines de fundo executam tarefas adicionais:

- Despachante: seleciona mensagens pelo escalonador e organiza as entregas.
- Relógio de reenvio: controla prazos, tentativas e reenvios.

### Confirmação e persistência

Antes de responder com `PUBLISH_ACK`, o broker grava a publicação no log e executa `fsync`.

Ao reiniciar com o mesmo diretório de dados, o broker relê o log e recompõe tópicos, assinaturas e entregas pendentes.

---

## 8. Protocolo

O quadro possui tamanho do corpo (`uint16`, big-endian), seguido pelo corpo de 1 a 256 bytes. O corpo começa pelo tipo da mensagem (1 byte).

| Comando | Código | Corpo depois do tipo | Bytes no fio |
|---|---|---|---:|
| PUBLISH | `0x01` | flags (bit 0 = crítica), topic_id, payload | 5 + payload |
| MESSAGE | `0x02` | flags, topic_id, delivery_id (4), payload | 9 + payload |
| PUBLISH_ACK | `0x03` | Sem corpo adicional; associado ao PUBLISH pela ordem | 3 |
| DELIVERY_ACK | `0x04` | delivery_id (4); sem resposta | 7 |
| HELLO | `0x10` | versão (1), client_id (2) | 6 |
| STATUS | `0x11` | papel (1 principal, 2 reserva), época (4) | 8 |
| PROMOTE | `0x12` | Sem corpo adicional; operador → reserva | 3 |
| CREATE_TOPIC / RESOLVE_TOPIC | `0x20` / `0x21` | tamanho (1), nome UTF-8 (1 a 63) | 4 + nome |
| TOPIC_ID | `0x22` | topic_id | 4 |
| DELETE_TOPIC / SUBSCRIBE / UNSUBSCRIBE | `0x23` / `0x24` / `0x25` | topic_id | 4 |
| OK | `0x26` | Sem corpo adicional | 3 |
| ERROR | `0x30` | código | 4 |

### Códigos de erro

| Categoria | Códigos | Comportamento do cliente |
|---|---|---|
| Quadro rejeitado | `0x01` INVALID_FRAME, `0x02` INVALID_MESSAGE, `0x03` UNSUPPORTED_VERSION, `0x04` HELLO_REQUIRED | Corrige a solicitação; não insiste |
| Terminais | `0x10` NO_SUBSCRIBERS, `0x11` TOPIC_NOT_FOUND, `0x12` TOPIC_REMOVING, `0x13` TOO_MANY_TOPICS | Avisa a aplicação (`OnError`) e descarta |
| Transitórios | `0x20` OVERLOADED, `0x21` STORAGE_UNAVAILABLE, `0x22` RECOVERING | Mantém na fila local e tenta novamente com recuo |
| Liderança | `0x30` NOT_LEADER, `0x31` ALREADY_PRINCIPAL | Procura o principal válido |

### Payload de temperatura

O payload possui 12 bytes, em big-endian, definido pela aplicação:

- `sensor_id`: uint16.
- `sequence`: uint32.
- `timestamp`: uint32 (Unix).
- `temp`: int16 em centésimos de °C.

Exemplo:

```text
00 07 00 00 01 9C 6A E1 F1 D0 0A 96
```

Representa o sensor 7, leitura 412, temperatura de 27,10 °C.

---

## 9. Parâmetros e limites

| Parâmetro | Valor | Componente |
|---|---|---|
| Corpo máximo do quadro / payload máximo | 256 / 249 bytes | `protocol` |
| Prazo do DELIVERY_ACK / recuo máximo | 5 s / 60 s | `broker/delivery` |
| Falhas antes da quarentena | 10 | `broker/delivery` |
| Escalonamento | 3 críticas : 1 normal, rodízio por sensor | `broker/sched` |
| Pendências por sensor | 1.000 (excedente: OVERLOADED) | `broker/sched` |
| Entregas em voo por assinante | 32 | `broker/server` |
| Log do broker | 512 MiB (excedente: STORAGE_UNAVAILABLE) | `broker/walstore` |
| Fila local do sensor | 10 MiB (excedente: `client.ErrQueueFull`) | `client` |
| Janela RECOVERING | 30 s (`-recovery`) | `cmd/broker` |

---

## 10. Decisões de implementação

- **Payload máximo de 249 bytes:** o MESSAGE possui quatro bytes a mais de cabeçalho. Todo PUBLISH aceito precisa poder ser entregue.
- **Época:** utiliza segundos Unix da promoção, gravados em `DATA/epoch` de forma atômica. A reserva não conhece a época do principal antigo; o relógio garante um número maior. Se o relógio estiver atrasado, utiliza a época anterior + 1. O cliente recusa brokers com época menor.
- **Um arquivo de log por época:** `DATA/log-<época>.wal`. A reserva promovida começa com um log novo e vazio, conforme a Seção 6.2.
- **topic_id:** utiliza o menor identificador livre, de forma determinística. Durante EM_REMOÇÃO, o ID permanece ocupado até a última entrega.
- **Reconexão:** quando um assinante retorna, o broker envia primeiro o STATUS e depois as pendências. A biblioteca guarda mensagens que chegam antes de o tópico ser resolvido.
- **Deduplicação:** a aplicação utiliza o par `sensor_id` + `sequence` para identificar mensagens já processadas, conforme a Seção 4.3.

---

## 11. Limitações conhecidas

- **Consumidor mais lento que os sensores:** a janela por assinante permite aplicar a prioridade e o rodízio, mas a espera se acumula no broker até a cota de 1.000 mensagens por sensor.
- **Publicação sequencial:** o publicador envia uma leitura por vez e aguarda o `PUBLISH_ACK` antes de enviar a próxima, limitando a vazão individual ao tempo necessário para confirmação em disco.
- **Sem autenticação ou criptografia:** conforme a Seção 3.6, o projeto foi desenvolvido para ambiente de testes, não para uma rede de produção exposta.
- **Promoção manual:** o operador precisa isolar o principal antigo antes de promover a reserva, evitando dois brokers atuando como principal.
- **Sem replicação síncrona do WAL:** a reserva não recebe continuamente as gravações do principal. Por isso, publicações já confirmadas pelo principal, mas ainda pendentes de entrega, podem não ser recuperadas se o armazenamento do principal ficar indisponível.

---

## 12. Encerramento

Para encerrar os processos, utilize `Ctrl+C` em cada terminal.

Os dados de execução são armazenados nos diretórios informados nos parâmetros `-data` e `-queue-dir`. Esses diretórios são criados automaticamente e podem ser removidos depois que todos os processos forem encerrados, caso queira iniciar uma demonstração limpa.
