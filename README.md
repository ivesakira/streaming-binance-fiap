# Pipeline de streaming: Binance → Confluent Cloud

Projeto da FIAP que captura trades de **BTC/USDT** via WebSocket da Binance, publica os eventos JSON em um tópico Kafka e produz métricas por janelas de um minuto com **Confluent Flink SQL**. A saída utiliza Avro com Schema Registry.

**Fluxo:** Binance `btcusdt@trade` → `producer_confluent.py` → `binance_trades_raw` (JSON) → Flink SQL (filtro, validação e janela) → `binance_trades_1m` (Avro).

O produtor é um **lote curto de 20 trades por execução**. O statement Flink é streaming enquanto estiver em estado `RUNNING`.

## Arquivos

| Arquivo | Finalidade |
| --- | --- |
| [Documentação em PDF](documentacao_pipeline_binance_fiap.pdf) | Relato, guia e prints da execução |
| [`producer_confluent.py`](producer_confluent.py) | Captura e publica 20 trades no Kafka |
| [`schema_binance_raw.json`](schema_binance_raw.json) | Esquema JSON usado na entrada |
| [`01_criar_saida_avro.sql`](01_criar_saida_avro.sql) | Cria a tabela/tópico Avro da saída |
| [`02_insert_streaming.sql`](02_insert_streaming.sql) | Executa filtro, validação e janela |
| [`03_verificar_saida.sql`](03_verificar_saida.sql) | Consulta as métricas agregadas |
| [`evidencias/`](evidencias/) | Capturas do cluster, tópicos, SQL e CLI |

## Pré-requisitos

- Python com `pip` no terminal. Os comandos abaixo usam PowerShell no Windows.
- Cluster Kafka no Confluent Cloud com tópico `binance_trades_raw`; Flink SQL e compute pool configurados na mesma região.
- Bootstrap server do cluster (formato `host:9092`) e **Kafka API key/secret** com permissão de escrita no tópico. A chave é do cluster Kafka, não uma Cloud API key.
- Acesso de rede ao WebSocket público da Binance e ao bootstrap server da Confluent.

Na demonstração, usamos o cluster Basic `binance-fiap` na AWS `us-east-1` e um tópico raw com uma partição. Ao reproduzir em outra conta, ajuste os identificadores `default` e `binance-fiap` nos arquivos SQL.

## Como executar

1. Crie o tópico Kafka `binance_trades_raw` no Confluent Cloud e configure o esquema JSON de valor com [`schema_binance_raw.json`](schema_binance_raw.json), como na demonstração. Copie o bootstrap server e crie uma Kafka API key/secret.
2. Selecione ambiente, cluster e compute pool no Flink SQL Workspace. Execute [`01_criar_saida_avro.sql`](01_criar_saida_avro.sql) **uma vez em modo Snapshot**. A saída usa `value.format = 'avro-registry'`.
3. Execute [`02_insert_streaming.sql`](02_insert_streaming.sql) em modo **Streaming** e verifique `RUNNING`. Caso já haja um INSERT ativo para essa saída, use o statement existente.
4. Na pasta deste projeto, instale as dependências e execute o produtor:

   ```powershell
   python -m pip install websockets confluent-kafka
   python .\producer_confluent.py
   ```

5. Informe `host:9092`, Kafka API key e API secret quando solicitado. As credenciais são lidas no terminal e **não ficam no repositório**. A publicação bem-sucedida termina com:

   ```text
   Confirmado 1/20: offset 0
   ...
   Confirmado 20/20: offset 19
   Pronto: 20 trades publicados em binance_trades_raw.
   ```

   Os offsets acima são apenas um exemplo; em um tópico com mensagens anteriores, eles serão diferentes.

6. Confira os eventos JSON em *Messages* no tópico raw. Depois que uma janela de um minuto fechar, execute [`03_verificar_saida.sql`](03_verificar_saida.sql) em modo **Snapshot**. O resultado traz `window_start`, `window_end`, `simbolo`, `qtd_trades`, `volume_btc` e `preco_medio_usdt`.
7. Ao concluir o teste, pare o statement do INSERT no Workspace ou pela CLI para encerrar o processamento.

**Dica:** se nenhuma janela aparecer imediatamente, aguarde a passagem do minuto e publique outro lote; a emissão depende do avanço da janela. O produtor pode ser executado outra vez para enviar mais 20 trades.

## Como o produtor funciona

1. `input()` e `getpass()` recebem bootstrap server e credenciais. O cliente Kafka é configurado com `SASL_SSL` e `PLAIN`.
2. `async with connect(FONTE)` abre o stream WebSocket `btcusdt@trade`. Cada `recv()` recebe uma mensagem; `json.loads()` permite filtrar `e == "trade"`.
3. `Producer.produce()` enfileira o **JSON original** em `binance_trades_raw`, usando o símbolo `s` como chave e o tempo de negociação `T` (milissegundos) como timestamp Kafka.
4. `poll(0)` despacha os callbacks de entrega. O callback imprime o offset confirmado ou registra a falha.
5. Após enfileirar 20 eventos, `flush(30)` aguarda mensagens pendentes. O programa falha se houver erros, pendências ou menos confirmações que envios.

A conversão numérica ocorre no **Flink SQL**: `p` (preço) e `q` (quantidade) chegam como strings e passam por `TRY_CAST(... AS DECIMAL(20, 8))`. A consulta aceita `trade` de `BTCUSDT` com preço e quantidade positivos; calcula `COUNT(*)`, `SUM(q)` e `AVG(p)` em janelas `TUMBLE` de um minuto sobre `$rowtime`.

## Resultado e alcance

O teste documentado mostrou quatro janelas concluídas, com **11, 9, 20 e 20 trades** (60 ao todo). Após outro lote, o offset da entrada chegou a 80; a captura da saída não comprova uma quinta janela fechada. O produtor é local e termina após cada lote: não há serviço de ingestão contínua ou CI/CD nesta entrega.

![Janelas agregadas no Confluent Cloud](evidencias/06_saida.png)

O exemplo de publicação por **GCP Pub/Sub**, explorado anteriormente, é separado. Este repositório documenta o fluxo final em **Confluent Cloud Kafka + Flink**.

## Referências

- [Binance Spot WebSocket Market Streams](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/ws-streams/~)
- [Confluent Python Client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [websockets: cliente asyncio](https://websockets.readthedocs.io/en/stable/reference/asyncio/client.html)
