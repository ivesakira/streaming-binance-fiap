SELECT
  window_start,
  window_end,
  simbolo,
  qtd_trades,
  volume_btc,
  preco_medio_usdt
FROM `default`.`binance-fiap`.`binance_trades_1m`
LIMIT 10;