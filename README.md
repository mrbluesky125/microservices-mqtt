# microservices-mqtt

Python microservice client and server implementation over MQTT, wire-compatible with the Qt/C++ `Microservice` and `MicroserviceClient` classes.

## Configuration

Connection settings can be passed directly to `Microservice` / `MicroserviceClient` or configured via environment variables:

- `BROKER_IP` (default: `localhost`)
- `BROKER_PORT` (default: `1883`)
- `BROKER_USERNAME` (default: `None`)
- `BROKER_PASSWORD` (default: `None`)

## Quickstart

```python
from microservicemqtt import Microservice, MicroserviceClient

with Microservice("demoService", broker="localhost", port=1883) as service:
    service.registerMethod("add", lambda params: params["a"] + params["b"])

    with MicroserviceClient("demoService", broker="localhost", port=1883) as client:
        client.waitForService(timeout=2.0)
        result = client.callMethod("add", {"a": 2, "b": 3}, timeout=1.0)
        print(result)  # 5
```
