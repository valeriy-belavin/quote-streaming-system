# Quote Streaming System

Два бинарника в workspace:

- `quote_server`: TCP управление подпиской + UDP стриминг котировок.
- `quote_client`: отправляет команду `STREAM` по TCP, принимает котировки по UDP и шлёт `Ping` keep-alive.

## Быстрый старт (локально)

В одном терминале:

```bash
cargo run -p quote_server -- --tcp 127.0.0.1:5555 --udp 127.0.0.1:5556 --interval-ms 300 --ping-timeout-ms 5000
```

В другом:

```bash
cargo run -p quote_client -- --tcp 127.0.0.1:5555 --udp-port 6000 --tickers AAPL,TSLA --ping-interval-ms 1000
```

## Протокол

TCP команда (клиент → сервер):

```
STREAM udp://<client_ip>:<client_port> <T1,T2,...>\n
```

UDP (сервер → клиент):

```
TICKER|PRICE|VOLUME|TIMESTAMP\n
```

Keep-alive:

- Клиент периодически отправляет UDP строку `Ping` на адрес/порт сервера, **откуда приходят котировки**.
- Если сервер не получает Ping дольше `--ping-timeout-ms`, сессия завершается.

Завершение:

- `quote_server` и `quote_client` корректно завершаются по Ctrl+C.
