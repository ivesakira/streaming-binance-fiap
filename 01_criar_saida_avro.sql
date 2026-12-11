CREATE TABLE `default`.`binance-fiap`.`binance_trades_1m` (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  simbolo STRING,
  qtd_trades BIGINT,
  volume_btc DECIMAL(20, 8),
  preco_medio_usdt DECIMAL(20, 8)
) DISTRIBUTED INTO 1 BUCKETS
WITH ('value.format' = 'avro-registry');