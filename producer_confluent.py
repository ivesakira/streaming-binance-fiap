"""Publica 20 trades BTC/USDT da Binance no Confluent Cloud.

Instalacao: python -m pip install websockets confluent-kafka
Execucao: python producer_confluent.py
"""

import asyncio
import json
from getpass import getpass

from confluent_kafka import Producer
from websockets.asyncio.client import connect


TOPICO = "binance_trades_raw"
FONTE = "wss://stream.binance.com:9443/ws/btcusdt@trade"
LIMITE = 20


async def main():
    servidor = input("Bootstrap server do cluster (host:9092): ").strip()
    chave = getpass("Kafka API key: ").strip()
    segredo = getpass("Kafka API secret: ").strip()

    if not all((servidor, chave, segredo)):
        raise ValueError("Bootstrap server, API key e API secret sao obrigatorios.")

    produtor = Producer({
        "bootstrap.servers": servidor,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": chave,
        "sasl.password": segredo,
        "client.id": "fiap-binance-producer",
    })

    confirmados = 0
    falhas = []

    def confirmar_entrega(erro, mensagem):
        nonlocal confirmados
        if erro is not None:
            falhas.append(str(erro))
            print(f"Falha ao publicar: {erro}")
        else:
            confirmados += 1
            print(f"Confirmado {confirmados}/{LIMITE}: offset {mensagem.offset()}")

    enviados = 0
    try:
        async with connect(FONTE) as websocket:
            while enviados < LIMITE:
                texto = await websocket.recv()
                evento = json.loads(texto)
                if evento.get("e") != "trade":
                    continue

                produtor.produce(
                    TOPICO,
                    key=evento["s"].encode("utf-8"),
                    value=texto.encode("utf-8"),
                    timestamp=int(evento["T"]),
                    callback=confirmar_entrega,
                )
                enviados += 1
                produtor.poll(0)
    finally:
        pendentes = produtor.flush(30)

    if falhas or pendentes or confirmados != enviados:
        raise RuntimeError(
            f"Publicacao incompleta: {confirmados}/{enviados} confirmados; "
            f"{pendentes} pendentes; {len(falhas)} falhas."
        )

    print(f"Pronto: {confirmados} trades publicados em {TOPICO}.")


if __name__ == "__main__":
    asyncio.run(main())
