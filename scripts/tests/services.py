"""Only use disposable middleware created by this invocation."""
import os
import socket
import subprocess
import uuid
from contextlib import contextmanager


@contextmanager
def middleware():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    stack = ["docker", "compose", "-p", "iot-it-" + uuid.uuid4().hex[:12],
             "-f", "deploy/e2e/compose.yml", "-f", "deploy/e2e/integration.yml"]
    env = dict(os.environ, TEST_KAFKA_PORT=port, APP_IMAGE="unused")

    def address(service, internal):
        return subprocess.check_output(stack + ["port", service, str(internal)], env=env, text=True).strip()

    try:
        subprocess.run(stack + ["up", "-d", "--wait", "--wait-timeout", "150",
                                "postgres", "kafka", "tdengine", "ack-test-broker"], env=env, check=True)
        yield dict(IOT_POSTGRES_TEST_DSN=f"postgres://iot:e2e@{address('postgres', 5432)}/iot?sslmode=disable",
                   IOT_ACK_TEST_BROKER="tcp://" + address("ack-test-broker", 1883),
                   IOT_TDENGINE_TEST_DSN=f"root:taosdata@http({address('tdengine', 6041)})/",
                   IOT_KAFKA_TEST_BROKERS=address("kafka", 9094))
    finally:
        subprocess.run(stack + ["down", "--volumes", "--remove-orphans"], env=env, check=True)
