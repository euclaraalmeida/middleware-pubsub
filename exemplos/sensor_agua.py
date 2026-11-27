"""Sensor de temperatura simulado. Execute com python -m exemplos.sensor_agua."""

import argparse
import logging
import math
import random
from threading import Condition, Event, Thread
from uuid import uuid4

from client.publicador import CAPACIDADE_FILA, IdentificacaoRecusada, Publicador
from shared.protocolo import ErroProtocolo, Resultado


INTERVALO_RECONEXAO = 5
LOG = logging.getLogger(__name__)


def enviar_leituras(cliente, parar, fila_alterada):
    """Opera o socket e drena a fila na ordem controlada pelo Publicador."""
    try:
        while not parar.is_set():
            with fila_alterada:
                fila_alterada.wait_for(lambda: parar.is_set() or cliente.pendentes > 0)
            if parar.is_set():
                break
            try:
                resultado = cliente.publicar_proxima(parar=parar)
            except (OSError, ErroProtocolo, IdentificacaoRecusada) as erro:
                LOG.warning("Falha de comunicação (%s). Nova tentativa em %s s.", erro, INTERVALO_RECONEXAO)
            else:
                if resultado in (Resultado.OK, Resultado.DESCARTADA_SEM_INSCRITOS):
                    with fila_alterada:
                        fila_alterada.notify_all()
                    continue
                if resultado is None:
                    break
                LOG.warning("Publicação mantida na fila. Nova tentativa em %s s.", INTERVALO_RECONEXAO)
            parar.wait(INTERVALO_RECONEXAO)
    finally:
        cliente.fechar()
        parar.set()
        with fila_alterada:
            fila_alterada.notify_all()


def simular(cliente, topico, intervalo, parar=None):
    """Gera leituras e mantém o envio em uma thread separada."""
    parar = Event() if parar is None else parar
    fila_alterada = Condition()
    emissor = Thread(target=enviar_leituras, args=(cliente, parar, fila_alterada))
    emissor.start()
    try:
        while not parar.is_set():
            with fila_alterada:
                if cliente.pendentes >= CAPACIDADE_FILA:
                    LOG.info("Fila cheia (%s leituras). Aguardando vaga.", CAPACIDADE_FILA)
                while not parar.is_set() and cliente.pendentes >= CAPACIDADE_FILA:
                    # O prazo também permite observar um pedido externo de parada.
                    fila_alterada.wait(timeout=0.2)
                if parar.is_set():
                    break
                temperatura = round(random.uniform(20, 30), 2)
                identificador = cliente.enfileirar(topico, temperatura)
                fila_alterada.notify_all()
            LOG.info("%s enfileirada em %s: %.2f °C", identificador, topico, temperatura)
            parar.wait(intervalo)
    finally:
        parar.set()
        with fila_alterada:
            fila_alterada.notify_all()
        emissor.join()


def main():
    parser = argparse.ArgumentParser(description="Simula a temperatura da água")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--porta", type=int, default=5000)
    parser.add_argument("--topico", default="agua/temperatura")
    parser.add_argument("--intervalo", type=float, default=1, help="Segundos entre leituras")
    identidade = parser.add_mutually_exclusive_group()
    identidade.add_argument("--cliente-id")
    identidade.add_argument("--sem-identificacao", action="store_true")
    args = parser.parse_args()
    if not math.isfinite(args.intervalo) or args.intervalo <= 0:
        parser.error("Use um intervalo positivo e finito")

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    cliente_id = None if args.sem_identificacao else args.cliente_id or f"sensor-{uuid4()}"
    cliente = Publicador(args.host, args.porta, cliente_id=cliente_id)
    try:
        simular(cliente, args.topico, args.intervalo)
    except KeyboardInterrupt:
        return 0
    except ErroProtocolo as erro:
        logging.error("Falha no sensor: %s", erro)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
