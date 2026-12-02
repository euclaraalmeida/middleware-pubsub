from contextlib import ExitStack
from queue import Empty
from threading import Event, Timer
from time import monotonic, sleep

from broker.estado import consultar_estado
from broker.servidor import BrokerTCP
from client.assinante import Assinante
from client.publicador import Publicador
from shared.protocolo import Operacao, Resultado


def test_sensor_publica_e_painel_recebe_temperaturas(tmp_path):
    # Mantém a descoberta dos testes unittest disponível sem pytest instalado.
    import pytest

    banco = tmp_path / "broker.db"
    topico = "agua/temperatura"
    temperaturas = (22.5, 23.25, 24.75)

    with ExitStack() as recursos:
        broker = recursos.enter_context(BrokerTCP(porta=0, banco=banco))
        painel = Assinante(*broker.endereco, cliente_id="painel-agua")
        recursos.callback(painel.fechar)
        painel.conectar()
        assert painel.criar_topico(topico).campos["resultado"] == Resultado.OK
        assert painel.inscrever(topico).campos["resultado"] == Resultado.OK

        sensor = Publicador(*broker.endereco, cliente_id="sensor-agua")
        recursos.callback(sensor.fechar)
        sensor.conectar()
        esperadas = {
            sensor.enfileirar(topico, temperatura): temperatura
            for temperatura in temperaturas
        }
        assert len(esperadas) == len(temperaturas)

        # Limita a espera mesmo se o publicador continuar reenvios sem ACK.
        parar_envio = Event()
        limite_envio = Timer(10, parar_envio.set)
        limite_envio.start()
        try:
            for _ in temperaturas:
                assert sensor.publicar_proxima(parar=parar_envio) == Resultado.OK
        finally:
            limite_envio.cancel()
            limite_envio.join()
        assert sensor.pendentes == 0

        recebidas = {}
        for _ in temperaturas:
            mensagem = painel.receber(timeout=3)
            assert mensagem.operacao == Operacao.ENTREGAR
            assert mensagem.campos["topico"] == topico
            uuid = mensagem.campos["uuid"]
            assert uuid not in recebidas
            recebidas[uuid] = mensagem.campos["temperatura"]
        assert recebidas == esperadas

        # O ACK do assinante pode ser gravado depois que a aplicação consome.
        estado_esperado = {
            "mensagens_pendentes": 0,
            "entregas_pendentes": 0,
            "concluidas": len(temperaturas),
        }
        prazo = monotonic() + 3
        estado = consultar_estado(banco)
        while estado != estado_esperado and monotonic() < prazo:
            sleep(0.01)
            estado = consultar_estado(banco)
        assert estado == estado_esperado
        with pytest.raises(Empty):
            painel.receber(timeout=0)
