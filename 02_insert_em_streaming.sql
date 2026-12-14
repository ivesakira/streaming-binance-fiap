INSERT INTO `default`.`binance-fiap`.`binance_trades_1m` (
  window_start, window_end, simbolo, qtd_trades, volume_btc, preco_medio_usdt
)
SELECT
  window_start,
  window_end,
  `s` AS simbolo,
  COUNT(*) AS qtd_trades,
  CAST(SUM(TRY_CAST(`q` AS DECIMAL(20, 8))) AS DECIMAL(20, 8)) AS volume_btc,
  CAST(AVG(TRY_CAST(`p` AS DECIMAL(20, 8))) AS DECIMAL(20, 8)) AS preco_medio_usdt
FROM TUMBLE(
  TABLE `default`.`binance-fiap`.`binance_trades_raw`,
  DESCRIPTOR($rowtime),
  INTERVAL '1' MINUTE
)
WHERE `e` = 'trade'
  AND `s` = 'BTCUSDT'
  AND TRY_CAST(`p` AS DECIMAL(20, 8)) > 0
  AND TRY_CAST(`q` AS DECIMAL(20, 8)) > 0
GROUP BY window_start, window_end, `s`;